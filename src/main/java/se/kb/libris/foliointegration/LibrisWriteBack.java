package se.kb.libris.foliointegration;

import com.fasterxml.jackson.databind.JsonNode;
import com.schibsted.spt.data.jslt.Expression;
import com.schibsted.spt.data.jslt.Parser;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.classic.methods.HttpPut;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.entity.UrlEncodedFormEntity;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.core5.http.*;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;

import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.CommonClientConfigs.SECURITY_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.*;

public class LibrisWriteBack {

    static String LIBRIS_BASE_URL = System.getenv("LIBRIS_BASE_URL");

    final static Properties props = new Properties() {{
        String sslCert = System.getenv("FOLIO_KAFKA_CLIENT_CERT");
        String bootstrapServers = System.getenv("FOLIO_KAFKA_SERVERS");

        put(BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getCanonicalName());
        put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getCanonicalName());
        put(GROUP_ID_CONFIG, "libris-integration"); // Must be a "unique" name. If shared with something in folio, we would "steal" events that they would miss.
        put(AUTO_OFFSET_RESET_CONFIG, "earliest");

        if (sslCert != null) {
            put(SECURITY_PROTOCOL_CONFIG, "SSL");
            put(SslConfigs.SSL_TRUSTSTORE_CERTIFICATES_CONFIG, sslCert);
            put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
        }
    }};
    final static Consumer<String, String> consumer = new KafkaConsumer<>(props);
    final static String topic = "folio.ALL.inventory.item";
    static {
        consumer.subscribe(Arrays.asList(topic));
        // TODO: Consumer.seek(long) // to our last handled timeStamp. No? Maybe no need.
    }

    public static boolean run() throws IOException, ParseException, SQLException {
        boolean changed = false;
        String librisAuthToken = getAuthToken();
        Connection connection = Storage.getConnection();

        // Collect and store folio/kafka events
        if (librisAuthToken != null) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(5));
            for (ConsumerRecord<String, String> record : records) {
                String key = record.key();
                String value = record.value();
                //Storage.log(String.format("Kafka event %s: key = %-10s value = %s", topic, key, value));

                try (PreparedStatement statement = connection.prepareStatement("INSERT OR REPLACE INTO folio_events(value) VALUES(?)")) {
                    statement.setString(1, value);
                    statement.execute();
                }
                connection.commit();
            }
        }

        for (int i = 0; i < 50; ++i) {
            // Act on the (one) next event from the queue
            try (PreparedStatement statement = connection.prepareStatement("SELECT id, value FROM folio_events ORDER BY id DESC LIMIT 1")) {
                statement.execute();
                try (ResultSet resultSet = statement.getResultSet()) {
                    if (resultSet.next()) {
                        int id = resultSet.getInt(1);
                        String value = resultSet.getString(2);

                        boolean writtenOk = handleEvent(value, librisAuthToken);

                        if (writtenOk) {
                            try (PreparedStatement deleteStatement = connection.prepareStatement("DELETE FROM folio_events WHERE id = ?")) {
                                deleteStatement.setLong(1, id);
                                deleteStatement.execute();
                            }
                            connection.commit();
                        }
                        changed |= writtenOk;
                    }
                }
            }
        }

        return changed;
    }

    private static boolean handleEvent(String event, String librisAuthToken) {
        try {
            Map eventMap = Storage.mapper.readValue(event, Map.class);
            Long eventTimeStamp = (Long) eventMap.get("eventTs");

            // Both creations and edits have "new". Updates also have "old". Deletes have only "old".
            // new/old does not really matter at this point, we only want to pick up the id of the holding regardless.
            Map eventItem;
            if (eventMap.get("type").equals("DELETE")) {
                eventItem = (Map) eventMap.get("old");
            }
            else {
                eventItem = (Map) eventMap.get("new");
            }
            String holdingId = (String) eventItem.get("holdingsRecordId");
            String holdingString = FolioWriting.getFromFolio("/holdings-storage/holdings/" + holdingId);
            if (holdingString == null) { // This can happen when stuff is deleted from folio.
                Storage.log("Could not get data for /holdings-storage/holdings/" + holdingId + " (ignoring event).");
                return true;
            }
            Map holdingMap = Storage.mapper.readValue(holdingString, Map.class);

            // Get the folio instance
            String instanceId = (String) holdingMap.get("instanceId");
            String instanceString = FolioWriting.getFromFolio("/instance-storage/instances/" + instanceId);
            if (instanceString == null) { // This can happen when stuff is deleted from folio.
                Storage.log("Could not get data for /holdings-storage/holdings/" + instanceId + " (ignoring event).");
                return true;
            }
            Map instanceMap = Storage.mapper.readValue(instanceString, Map.class);
            String librisInstanceUri = (String) instanceMap.get("sourceUri");

            // This is a bit hacky, but folio records typically have sourceUri for prod, not env-specific.
            String baseUrl = System.getenv("LIBRIS_BASE_URL");
            if ( !baseUrl.startsWith("https://libris.kb.se") && librisInstanceUri != null && librisInstanceUri.startsWith("https://libris.kb.se") ) {
                if (baseUrl.startsWith("https://libris-qa.kb.se"))
                    librisInstanceUri = librisInstanceUri.replace("https://libris.kb.se", "https://libris-qa.kb.se");
                else if (baseUrl.startsWith("https://libris-stg.kb.se"))
                    librisInstanceUri = librisInstanceUri.replace("https://libris.kb.se", "https://libris-stg.kb.se");
                else if (baseUrl.startsWith("https://libris-dev.kb.se"))
                    librisInstanceUri = librisInstanceUri.replace("https://libris.kb.se", "https://libris-dev.kb.se");
            }

            // Get _all_ holdings for this instance
            String allHoldingsString = FolioWriting.getFromFolio("/holdings-storage/holdings?offset=0&limit=2000&query=instanceId=" + instanceId);
            Map allHoldingsMap = Storage.mapper.readValue(allHoldingsString, Map.class);
            List allHoldingsList = (List) allHoldingsMap.get("holdingsRecords");

            // Get all the items for these holdings, and split them, some are going to S, some to SRo
            List allSItems = new ArrayList();
            List allSRoItems = new ArrayList();
            boolean thereAreSerialHoldings = false;
            for (Object holding : allHoldingsList) {
                if (holding instanceof Map listedHoldingMap) {
                    doReverseLookups(listedHoldingMap);

                    String holdingType = (String) listedHoldingMap.get("holdingsTypeId");
                    if (holdingType != null && holdingType.equals("Serial"))
                        thereAreSerialHoldings = true;

                    String itemsString = FolioWriting.getFromFolio("/inventory/items-by-holdings-id?offset=0&limit=2000&query=holdingsRecordId=" + listedHoldingMap.get("id"));
                    Map itemsMap = Storage.mapper.readValue(itemsString, Map.class);

                    // TEMP, ASSUMPTIONS ABOUT KB SIGEL BASED ON LOCATION. THIS SHOULD NOT REMAIN
                    String sigel = "S";
                    if (listedHoldingMap.get("permanentLocationId").equals("Rogge")) {
                        sigel = "SRo";
                    }
                    //Storage.log("  (choosing libris holding:) passing " + listedHoldingMap.get("id") + " location: " + listedHoldingMap.get("permanentLocationId") + " belongs to " + sigel);
                    String libraryUri = new URI("https://libris.kb.se/library/"+sigel).toString();
                    List items = (List) itemsMap.get("items");
                    for (Object item : items) {
                        if (item instanceof Map itemMap) {
                            // ARTIFICIAL PROPERTIES FOR JSLT
                            itemMap.put("folioBaseUrl", System.getenv("FOLIO_BASE_URL"));
                            itemMap.put("librisLibraryUri", libraryUri);
                            itemMap.put("instanceId", instanceId); // the folio instance GUID
                            itemMap.put("holdingId", listedHoldingMap.get("id")); // the folio holding GUID
                        }
                    }
                    if (sigel.equals("S")) {
                        allSItems.addAll( items );
                    } else {
                        allSRoItems.addAll( items );
                    }
                }
            }

            // Serial holdings means we should *NOT* write anything to libris (or the component lists explode).
            if (!thereAreSerialHoldings) {
                doReverseLookups(allSItems);
                writeItemList(allSItems, "https://libris.kb.se/library/S", "S", librisInstanceUri, librisAuthToken);

                doReverseLookups(allSRoItems);
                writeItemList(allSRoItems, "https://libris.kb.se/library/SRo", "SRo", librisInstanceUri, librisAuthToken);
            }

            return true;

        } catch (Exception e) {
            Storage.log("Failed handling KAFKA event. Will retry. The event from KAFKA was this:\n" + event, e);
        }
        return false;
    }

    private static void writeItemList(List items, String libraryUri, String sigel, String librisInstanceUri, String librisAuthToken) throws URISyntaxException, ProtocolException, IOException {
        // Having a libris bibliographic URI + Library URI means we can identify the libris holding record in question.
        URI findHoldUri = new URI(LIBRIS_BASE_URL);
        findHoldUri = findHoldUri.resolve("/_findhold?library=" + libraryUri + "&id=" + librisInstanceUri);
        String[] librisHoldingUriListAndEtag = doLibrisGet(findHoldUri);
        if (librisHoldingUriListAndEtag == null) {
            //Storage.log("Was unable to find the LIBRIS holding record for " + libraryUri + " and " + librisInstanceUri + " Ignoring.");
            return;
        }
        List librisHoldingUriList = Storage.mapper.readValue(librisHoldingUriListAndEtag[0], List.class);
        if (librisHoldingUriList.isEmpty()) {
            //Storage.log("Unable to locate libris holding record for instance: " + librisInstanceUri + " and library " + libraryUri + " No holding to write to, ignoring.");
            return;
        }
        String librisHoldingUri = (String) librisHoldingUriList.get(0);
        String[] librisHoldingRecordAndEtag = doLibrisGet(new URI(librisHoldingUri));
        Map librisHoldingMap = Storage.mapper.readValue(librisHoldingRecordAndEtag[0], Map.class);

        // Apply the JSLT transform to our folio holding and items, to get a libris component-list
        //Storage.log("incoming to JSLT: " + Storage.mapper.writeValueAsString(items));
        Map jsltInput = Map.of("items", items);
        Expression writebackJSLT = Parser.compileString(Format.librisWritebackJsltConversion, new ArrayList<>()); // no extra functions for now.
        JsonNode originalJsonNode = Storage.mapper.valueToTree(jsltInput);
        JsonNode transformedJsonNode = writebackJSLT.apply(originalJsonNode);
        List newLibrisComponentList = Storage.mapper.treeToValue(transformedJsonNode, List.class);
        //Storage.log("out of JSLT: " + Storage.mapper.writeValueAsString(newLibrisComponentList));

        // Set the proper ShelfMark and shelfControlNumber on each item.
        //for (Object o : newLibrisComponentList) {
        for (int i = 0; i < newLibrisComponentList.size(); ++i) {
            Object o = newLibrisComponentList.get(i);

            Map folioItem = (Map) items.get(i);
            String folioItemId = (String) folioItem.get("id");

            if (o instanceof Map convertedItem) {

                // This stuff arrives as:
                // .shelfMark = Sv2023Q [OR] Sv2023Q · 346346 [OR] Sv2023Q · 346346 · hylletikett

                // The end result should be something like:
                // .shelfControlNumber	"1815"
                // .shelfMark            [0] {@id : link-to-Sv2023Q...}
                // .shelfLabel          hylletikett

                // If an item has a multi-part shelfMark, the first is the "suite" (sequence) the second is the number from that sequence, the third if any is the shelfLabel
                // The sequence must be replaced by a link in libris.
                // If there was no sequence number, one must be taken from the sequence.

                if (convertedItem.containsKey("shelfMark")) {
                    Object sm = convertedItem.get("shelfMark");
                    if (sm instanceof List l) {
                        sm = l.get(0);
                    }
                    Map shelfMarkMap = ((Map) sm);
                    Object label = shelfMarkMap.get("label");
                    if (label instanceof List l) {
                        label = l.get(0);
                    }
                    String shelfMarkString = ( (String) label ).trim();

                    String[] parts = shelfMarkString.split("·");
                    String sequenceString = null;
                    String controlNumberString = null;
                    String sequenceQualifier = null;
                    String shelfLabelString = null;
                    String sequenceUri = null;
                    if (parts.length > 0) {
                        sequenceString = parts[0].trim();
                    }

                    //Storage.log("** Based on sequence linkup input: " + shelfMarkString);

                    // Lookup alternatives for qualifiers
                    Map<String, String> qualifierToUri = lookupShelfMarkSequences(sequenceString);
                    List<String> orderedQualifiers = new ArrayList<>(qualifierToUri.keySet());
                    orderedQualifiers.sort( Comparator.comparingInt(String::length) ); // We need to check "abcd" before "ab", or we miss the longer one.
                    orderedQualifiers = orderedQualifiers.reversed();

                    if (parts.length > 1) {
                        controlNumberString = parts[1].trim();
                        if (!controlNumberString.equals("")) {
                            for (String existingQualifier : orderedQualifiers) {
                                if (controlNumberString.startsWith(existingQualifier.trim())) {
                                    sequenceQualifier = existingQualifier;
                                    sequenceUri = qualifierToUri.get(sequenceQualifier);
                                    controlNumberString = controlNumberString.replace(sequenceQualifier, "").trim();
                                    if (controlNumberString.equals(""))
                                        controlNumberString = null;
                                    break;
                                }
                            }
                        }
                    }

                    if (sequenceUri == null) {
                        //Storage.log("  no qualifier match found.");
                        if (qualifierToUri.containsKey("__none")) {
                            //Storage.log("  But there also is a linkable sequence that lacks qualifier!");
                            sequenceUri = qualifierToUri.get("__none");
                        }
                    }

                    if (parts.length > 2) {
                        shelfLabelString = parts[2].trim();
                    }

                    if (sequenceUri != null) { // Link a found shelfMark sequence.
                        Storage.log("For " + librisHoldingUri + " based on input string \"" + shelfMarkString + "\" looked up \"" + sequenceString + "\" and found " + sequenceUri + " with the qualifier: \"" + sequenceQualifier + "\"");
                        convertedItem.put("shelfMark", List.of(Map.of("@id", sequenceUri)));
                        if (controlNumberString == null) { // There appears to be only a "signum svit" but no sequence number here
                            controlNumberString = reserveShelfControlNumber(sequenceUri, librisAuthToken, sigel);
                            if (controlNumberString != null) {
                                convertedItem.put("shelfControlNumber", controlNumberString);
                                Storage.log("Reserved the sequence number " + controlNumberString + " from " + sequenceUri);
                                updateFolioShelfControlNumber(folioItemId, controlNumberString);
                            } else {
                                Storage.log("Was unable to reserve a sequence number from: " + sequenceString + " / " + sequenceUri);
                            }
                        } else {
                            convertedItem.put("shelfControlNumber", controlNumberString);
                            Storage.log("Sequence number: " + controlNumberString + " already present, not reserving new number.");
                        }
                        if (shelfLabelString != null) {
                            convertedItem.put("shelfLabel", shelfLabelString);
                        }
                    }
                    else {
                        Storage.log("For " + librisHoldingUri + " based on input string \"" + shelfMarkString + "\" found no shelf mark sequence for: \"" + sequenceString + "\" (qualifier: \"" + sequenceQualifier + "\") in libris. Leaving shelf mark as is.");
                    }
                }

            }
        }

        // Replace the old hasComponent list with the new one.
        List graphList = (List) librisHoldingMap.get("@graph");
        while (graphList.size() > 2) { // we don't want "lens cards" and such crap, just the plain data for this record.
            graphList.removeLast();
        }
        Map mainEntity = (Map) graphList.get(1);
        // No empty componentLists.
        if (newLibrisComponentList.isEmpty()) {
            mainEntity.remove("hasComponent");
        } else {
            mainEntity.put("hasComponent", newLibrisComponentList);
        }
        librisHoldingMap.remove("@context");

        // Write to LIBRIS
        int writeResultCode = 0;
        do {
            writeResultCode = writeLibrisRecord(librisHoldingUri, librisHoldingMap, librisHoldingRecordAndEtag[1], librisAuthToken, sigel);
        } while (writeResultCode == 429); // If we get a 429 (concurrent modification) try again.
    }

    private static void updateFolioShelfControlNumber(String itemId, String newShelfControlNumber) throws IOException {
        //Storage.log(" ** handling update of folio item: " + itemId + " Setting shelf control number: " + newShelfControlNumber);
        String itemString = FolioWriting.getFromFolio("/inventory/items/" + itemId);
        //Storage.log(" DIRECT GET ON ITEM: " + itemString);

        Map item = Storage.mapper.readValue(itemString, Map.class);
        //item.remove("_version");

        String sequence = (String) item.get("itemLevelCallNumber");
        item.put("itemLevelCallNumber", sequence + " " + newShelfControlNumber);

        String updatedItemString = Storage.mapper.writeValueAsString(item);
        FolioWriting.putToFolio("/inventory/items/" + itemId, updatedItemString);
        Storage.log("Wrote/updated folio item: " + itemId + " with itemLevelCallNumber (shelf control number): " + newShelfControlNumber);
    }

    private static String reserveShelfControlNumber(String sequenceUri, String librisAuthToken, String sigel) throws URISyntaxException, IOException, ProtocolException {
        String[] librisShelfMarkRecordAndEtag = doLibrisGet( new URI(sequenceUri) );
        if (librisShelfMarkRecordAndEtag[2].equals("200")) {
            String etag = librisShelfMarkRecordAndEtag[1];
            String data = librisShelfMarkRecordAndEtag[0];
            //Storage.log("LOOKED UP SHELF SEQUENCE: " + data);
            Map dataMap = Storage.mapper.readValue(data, Map.class);
            List graphList = (List) dataMap.get("@graph");
            Map mainEntity = (Map) graphList.get(1);
            Integer nextNumber = null;
            if (mainEntity.get("nextShelfControlNumber") instanceof Integer)
                nextNumber = (Integer) mainEntity.get("nextShelfControlNumber");
            else if (mainEntity.get("nextShelfControlNumber") instanceof String nextString) {
                nextNumber = Integer.parseInt(nextString);
            }
            else {
                Storage.log("Broken nextShelfControlNumber for signum suite: " + sequenceUri + " : " + mainEntity.get("nextShelfControlNumber"));
            }

            mainEntity.put("nextShelfControlNumber", nextNumber+1);

            // Cut out the stuff we don't want to write back:
            dataMap.remove("@context");
            while (graphList.size() > 2) {
                graphList.removeLast();
            }

            //String newRecordData = Storage.mapper.writeValueAsString(dataMap);
            //Storage.log(" ** WAS NOW ABOUT TO WRITEBACK: " + newRecordData);

            // Write to LIBRIS
            int writeResultCode = 0;
            do {
                writeResultCode = writeLibrisRecord(sequenceUri, dataMap, etag, librisAuthToken, sigel);
            } while (writeResultCode == 429); // If we get a 429 (concurrent modification) try again.

            // IF WRITE OK:
            return ""+nextNumber;
        }
        return null;
    }

    private static Map<String, String> lookupShelfMarkSequences(String name) throws URISyntaxException, IOException, ProtocolException {
        URI findUri = new URI(LIBRIS_BASE_URL);

        String[] response = doLibrisGet(findUri.resolve("/find?_limit=200&_q=type:ShelfMarkSequence%20" + URLEncoder.encode("\""+name+"\"", StandardCharsets.UTF_8)));
        if (response == null) // This means a 400 (our fault), ignore and move on.
            return new HashMap<>();

        if (response[2].equals("200")) {
            Map searchResultMap = Storage.mapper.readValue(response[0], Map.class);
            if (searchResultMap.containsKey("items")) {

                Map<String, String> result = new HashMap<>();

                List items = (List)searchResultMap.get("items");

                for (Object o : items) {
                    if (o instanceof Map item) {

                        String candidateLabel = null;
                        if (item.containsKey("label")) {
                            Object ol = item.get("label");
                            if (ol instanceof String labelString) {
                                candidateLabel = labelString;
                            } else if (ol instanceof List l) {
                                if (l.size() > 0)
                                    candidateLabel = (String) l.get(0);
                            }
                        }

                        String candidateQualifier = null;
                        if (item.containsKey("qualifier")) {
                            Object ql = item.get("qualifier");
                            if (ql instanceof String qualifierString) {
                                candidateQualifier = qualifierString;
                            } else if (ql instanceof List l) {
                                if (l.size() > 0)
                                    candidateQualifier = (String) l.get(0);
                            }
                        }

                        if (name.equals(candidateLabel)) {
                            if (candidateQualifier != null)
                                result.put(candidateQualifier, (String) item.get("@id"));
                            else
                                result.put("__none", (String) item.get("@id"));
                        }
                    }
                }
                //Storage.log("  looking for sequences to link for name: " + name + " and found these qualifiers: " + result);
                return result;
            }
        }
        return null;
    }

    // Returns response (0) and ETAG (1), null for a specific case of _findhold, (or throws)
    private static String[] doLibrisGet(URI uri) throws IOException, ProtocolException {
        try (CloseableHttpClient httpClient = HttpClientBuilder.create().setUserAgent("FOLIO/LibrisXL integration").build()) {

            HttpGet request = new HttpGet(uri);
            RequestConfig config = RequestConfig.custom()
                    .setConnectionRequestTimeout(Timeout.ofSeconds(5)).setConnectionKeepAlive(TimeValue.ofSeconds(5)).build();
            request.setConfig(config);

            request.setHeader("Accept", "application/ld+json");
            request.setHeader("User-Agent", "FOLIO integration");
            ClassicHttpResponse response = httpClient.execute(request);

            Header etagHeader =  response.getHeader("ETag");
            String etag = null;
            if (etagHeader != null)
                etag = etagHeader.getValue();

            String responseText = EntityUtils.toString(response.getEntity());

            if (response.getCode() == 400) { // This is what you get if you _findhold for a bib that doesn't exist.
                Storage.log("LIBRIS GET for " + uri + " failed with code: " + response.getCode() + " : " + responseText);
                return null;
            }

            if (response.getCode() != 200)
                throw new RuntimeException("LIBRIS GET for " + uri + " failed with code: " + response.getCode() + " : " + responseText);

            String[] tuple = {responseText, etag, ""+response.getCode()};
            return tuple;
        }
    }

    // Turn FOLIO GUIDS (where we know what they mean) back into meaningful strings.
    private static void doReverseLookups(Object folioData)
    {
        if (folioData instanceof Map m) {
            // This is surprisingly OK! One would think it would throw a ConcurrentModification thingy?
            // But is actually OK since the keyset remains unchanged (only the value is replaced). TIL.
            for (Object key : m.keySet()) {
                if (!key.equals("id")) {
                    if (m.get(key) instanceof String s) {
                        if (Format.guidReverseLookup.containsKey(s)) {
                            m.put(key, Format.guidReverseLookup.get(s));
                        }
                    }

                    doReverseLookups(m.get(key));
                }
            }
        } else if(folioData instanceof List l) {
            Iterator it = l.iterator();
            List<String> toBeAdded = new ArrayList<>(1);
            while(it.hasNext()) {
                Object o = it.next();
                if (o instanceof String s && Format.guidReverseLookup.containsKey(s)) {
                    it.remove();
                    toBeAdded.add(Format.guidReverseLookup.get(s));
                } else {
                    doReverseLookups(o);
                }
            }
            l.addAll(toBeAdded);
        }
    }

    public static String getAuthToken() throws IOException, ParseException {
        final String loginUrl = System.getenv("LIBRIS_LOGIN_URL");
        final String clientId = System.getenv("LIBRIS_CLIENT_ID");
        final String clientSecret = System.getenv("LIBRIS_CLIENT_SECRET");

        try (CloseableHttpClient httpClient = HttpClientBuilder.create().setUserAgent("FOLIO/LibrisXL integration").build()) {

            HttpPost request = new HttpPost(loginUrl);
            RequestConfig config = RequestConfig.custom()
                    .setConnectionRequestTimeout(Timeout.ofSeconds(5)).setConnectionKeepAlive(TimeValue.ofSeconds(5)).build();
            request.setConfig(config);

            request.setHeader("Accept", "application/json");
            request.setHeader("User-Agent", "FOLIO integration");

            final List<NameValuePair> params = new ArrayList<>();
            params.add(new BasicNameValuePair("client_id", clientId));
            params.add(new BasicNameValuePair("client_secret", clientSecret));
            params.add(new BasicNameValuePair("grant_type", "client_credentials"));
            request.setEntity(new UrlEncodedFormEntity(params));

            ClassicHttpResponse response = httpClient.execute(request);
            if (response.getCode() == 200) {
                String responseText = EntityUtils.toString(response.getEntity());
                Map responseMap = Storage.mapper.readValue(responseText, Map.class);
                String token = (String) responseMap.get("access_token");
                return token;
            } else {
                Storage.log("Failed retrieving authentication token from " + loginUrl + " got: " + response.getCode() + " with message: " + EntityUtils.toString(response.getEntity()));
                return null;
            }
        }
    }

    private static final HashMap<String, Instant> writeCycleProtection = new HashMap<>();

    public static int writeLibrisRecord(String librisUri, Map librisData, String ETag, String authToken, String writingAsSigel) throws IOException, ParseException {
        if (writeCycleProtection.containsKey(librisUri)) {
            Instant when = writeCycleProtection.get(librisUri);
            if (when.isAfter(Instant.now().minus(2, ChronoUnit.SECONDS))) {
                // We just wrote this thing, don't do it again.
                Storage.log("Already wrote " + librisUri + " seconds ago, not doing it again.");
                return 204;
            }
        }
        if (writeCycleProtection.size() > 200)
            writeCycleProtection.clear();
        writeCycleProtection.put(librisUri, Instant.now());
        //Storage.log("No cycle ok to write " + librisUri);

        try (CloseableHttpClient httpClient = HttpClientBuilder.create().build()) {

            HttpPut request = new HttpPut(librisUri);
            RequestConfig config = RequestConfig.custom()
                    .setConnectionRequestTimeout(Timeout.ofSeconds(5)).setConnectionKeepAlive(TimeValue.ofSeconds(5)).build();
            request.setConfig(config);

            request.setHeader("Content-Type", "application/ld+json");
            request.setHeader("If-Match", ETag);
            request.setHeader("User-Agent", "FOLIO integration");
            request.setHeader("XL-Active-Sigel", writingAsSigel);
            request.setHeader("Authorization", authToken);

            request.setEntity(new StringEntity(Storage.mapper.writeValueAsString(librisData)));

            ClassicHttpResponse response = httpClient.execute(request);
            if (response.getCode() == 204) {
                Storage.log("Wrote to " + librisUri);
            }
            else if (response.getCode() != 429){
                Storage.log("Failed writing " + librisUri + " to LIBRIS, got: " + response.getCode() + " with message: " + EntityUtils.toString(response.getEntity()));
            }
            return response.getCode();
        }
    }
}
