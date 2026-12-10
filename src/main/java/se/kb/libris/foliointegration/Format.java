package se.kb.libris.foliointegration;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.schibsted.spt.data.jslt.Function;
import com.schibsted.spt.data.jslt.Parser;
import com.schibsted.spt.data.jslt.Expression;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ParseException;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;

public class Format {

    static String instanceJsltConversion = null;
    static String holdingJsltConversion = null;
    static String itemJsltConversion = null;

    static Expression instanceJSLT = null;
    static Expression holdingJSLT = null;
    static Expression itemsJSLT = null;

    public static String librisWritebackJsltConversion = null;
    static Instant lastJsltUpdate = Instant.ofEpochMilli(0);

    public static Map<String, String> guidReverseLookup = new HashMap<>();

    private static List<Consumer<Object>> lookupFunctions = new ArrayList<>();
    static {
        try {

            populateStandardLookup(
                    "holdings-sources?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "holdingsRecordsSources",
                    "__FOLIO_LOOKUP_HOLDING_SOURCE",
                    "name",
                    false
            );

            populateStandardLookup(
                    "locations?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "locations",
                    "__FOLIO_LOOKUP_LOCATION_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "instance-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "instanceTypes",
                    "__FOLIO_LOOKUP_INSTANCE_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "instance-note-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "instanceNoteTypes",
                    "__FOLIO_LOOKUP_INSTANCE_NOTE_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "alternative-title-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "alternativeTitleTypes",
                    "__FOLIO_LOOKUP_ALTTITLETYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "identifier-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "identifierTypes",
                    "__FOLIO_LOOKUP_IDENTIFIER_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "instance-formats?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "instanceFormats",
                    "__FOLIO_LOOKUP_INSTANCE_FORMAT_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "subject-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "subjectTypes",
                    "__FOLIO_LOOKUP_SUBJECT_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "subject-sources?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "subjectSources",
                    "__FOLIO_LOOKUP_SUBJECT_SOURCE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "classification-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "classificationTypes",
                    "__FOLIO_LOOKUP_CLASSIFICATION_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "electronic-access-relationships?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "electronicAccessRelationships",
                    "__FOLIO_LOOKUP_ELECTRONIC_ACCESS_RELATIONSHIP_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "modes-of-issuance?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "issuanceModes",
                    "__FOLIO_LOOKUP_MODE_OF_ISSUANCE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "contributor-name-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "contributorNameTypes",
                    "__FOLIO_LOOKUP_CONTRIBUTOR_NAME_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "statistical-codes?query=cql.allRecords=1%20sortby%20code&limit=5000",
                    "statisticalCodes",
                    "__FOLIO_LOOKUP_STATISTICAL_CODES_GUID",
                    "code",
                    false
            );

            populateStandardLookup(
                    "call-number-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "callNumberTypes",
                    "__FOLIO_LOOKUP_CALL_NUMBER_TYPES_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "loan-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "loantypes",
                    "__FOLIO_LOOKUP_LOAN_TYPES_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "material-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "mtypes",
                    "__FOLIO_LOOKUP_MATERIAL_TYPES_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "item-note-types?query=cql.allRecords=1%20sortby%20name&limit=5000",
                    "itemNoteTypes",
                    "__FOLIO_LOOKUP_ITEM_NOTE_TYPES_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "instance-date-types?limit=5000&query=cql.allRecords=1",
                    "instanceDateTypes",
                    "__FOLIO_LOOKUP_INSTANCE_DATE_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "contributor-types?query=cql.allRecords=1&limit=5000",
                    "contributorTypes",
                    "__FOLIO_LOOKUP_CONTRIBUTOR_TYPE_GUID",
                    "name",
                    false
            );

            populateStandardLookup(
                    "holdings-types?query=cql.allRecords=1&limit=5000",
                    "holdingsTypes",
                    "__FOLIO_LOOKUP_HOLDING_TYPES_GUID",
                    "name",
                    false
            );

        } catch (IOException ioe) {
            Storage.log("Failed startup lookup of FOLIO GUIDs or other external resources.", ioe);
            System.exit(1);
        }

        if (!lookupJsltConversions()) {
            Storage.log("Failed startup lookup of FOLIO GUIDs or other external resources.");
            System.exit(1);
        }
    }

    private static void populateStandardLookup(String query, String listName, String lookupCode, String property, boolean verbose) throws IOException {

        Map<String, String> nameToGuidResult = new HashMap<>();
        String response = FolioWriting.getFromFolio(query);

        if (verbose) {
            Storage.log("Created a lookup out of:\n" + response);
        }

        Map responseMap = Storage.mapper.readValue(response, Map.class);
        List<Map> elements = (List<Map>) responseMap.get(listName);
        for (Map element : elements) {
            nameToGuidResult.put((String)element.get(property), (String)element.get("id"));

            // So we can reverse-lookup the GUIDS back to whatever we had.
            guidReverseLookup.put((String)element.get("id"), (String)element.get(property));
        }

        lookupFunctions.add( o -> jsltFolioLookup(o, lookupCode, nameToGuidResult) );
        if (verbose) {
            Storage.log("into:\n" + nameToGuidResult);
        }
    }

    private static void jsltFolioLookups(Object node) {
        for (var c : lookupFunctions) {
            c.accept(node);
        }
    }

    public static boolean lookupJsltConversions() {

        Instant now = Instant.now();
        if (now.isBefore(lastJsltUpdate.plus(10, ChronoUnit.SECONDS)))
            return false;
        lastJsltUpdate = now;

        String instanceJsltUrl = System.getenv("INSTANCE_JSLT_URL");
        String holdingJsltUrl = System.getenv("HOLDING_JSLT_URL");
        String itemJsltUrl = System.getenv("ITEM_JSLT_URL");
        String writebackJsltUrl = System.getenv("LIBRIS_WRITEBACK_JSLT_URL");

        try (CloseableHttpClient httpClient = HttpClientBuilder.create().setUserAgent("FOLIO/LibrisXL integration").build()) {

            // Get instance conversion
            {
                URI uri = new URI(instanceJsltUrl);
                HttpGet request = new HttpGet(uri);
                RequestConfig config = RequestConfig.custom()
                        .setConnectionRequestTimeout(Timeout.ofSeconds(5)).setConnectionKeepAlive(TimeValue.ofSeconds(5)).build();
                request.setConfig(config);
                ClassicHttpResponse response = httpClient.execute(request);
                String responseText = EntityUtils.toString(response.getEntity());
                if (response.getCode() != 200) {
                    Storage.log("Failed JSLT (instance) lookup: " + response);
                    return false;
                }

                if (responseText != null) {
                    if (instanceJsltConversion == null || !instanceJsltConversion.equals(responseText)) {
                        instanceJsltConversion = responseText;
                        Storage.log("Obtained a new set of conversion rules (instance).");
                    }
                }
            }

            // Get holding conversion
            {
                URI uri = new URI(holdingJsltUrl);
                HttpGet request = new HttpGet(uri);
                RequestConfig config = RequestConfig.custom()
                        .setConnectionRequestTimeout(Timeout.ofSeconds(5)).setConnectionKeepAlive(TimeValue.ofSeconds(5)).build();
                request.setConfig(config);
                ClassicHttpResponse response = httpClient.execute(request);
                String responseText = EntityUtils.toString(response.getEntity());
                if (response.getCode() != 200) {
                    Storage.log("Failed JSLT (holding) lookup: " + response);
                    return false;
                }

                if (responseText != null) {
                    if (holdingJsltConversion == null || !holdingJsltConversion.equals(responseText)) {
                        holdingJsltConversion = responseText;
                        Storage.log("Obtained a new set of conversion rules (holding).");
                    }
                }
            }

            // Get item conversion
            {
                URI uri = new URI(itemJsltUrl);
                HttpGet request = new HttpGet(uri);
                RequestConfig config = RequestConfig.custom()
                        .setConnectionRequestTimeout(Timeout.ofSeconds(5)).setConnectionKeepAlive(TimeValue.ofSeconds(5)).build();
                request.setConfig(config);
                ClassicHttpResponse response = httpClient.execute(request);
                String responseText = EntityUtils.toString(response.getEntity());
                if (response.getCode() != 200) {
                    Storage.log("Failed JSLT (item) lookup: " + response);
                    return false;
                }

                if (responseText != null) {
                    if (itemJsltConversion == null || !itemJsltConversion.equals(responseText) ) {
                        itemJsltConversion = responseText;
                        Storage.log("Obtained a new set of conversion rules (item).");
                    }
                }
            }

            // Get write-back conversion
            {
                URI uri = new URI(writebackJsltUrl);
                HttpGet request = new HttpGet(uri);
                RequestConfig config = RequestConfig.custom()
                        .setConnectionRequestTimeout(Timeout.ofSeconds(5)).setConnectionKeepAlive(TimeValue.ofSeconds(5)).build();
                request.setConfig(config);
                ClassicHttpResponse response = httpClient.execute(request);
                String responseText = EntityUtils.toString(response.getEntity());
                if (response.getCode() != 200) {
                    Storage.log("Failed JSLT (writeback) lookup: " + response);
                    return false;
                }

                if (responseText != null) {
                    if (librisWritebackJsltConversion == null || !librisWritebackJsltConversion.equals(responseText) ) {
                        librisWritebackJsltConversion = responseText;
                        Storage.log("Obtained a new set of conversion rules (writeback).");
                    }
                }
            }

            Collection<Function> functions = Collections.singleton(new ExposedDecodeFunction());
            instanceJSLT = Parser.compileString(instanceJsltConversion, functions);
            holdingJSLT = Parser.compileString(holdingJsltConversion, functions);
            itemsJSLT = Parser.compileString(itemJsltConversion, functions);

        } catch (IOException | URISyntaxException | ParseException e) {
            Storage.log("Failed JSLT lookup.", e);
            return false;
        }

        return true;
    }

    private static List<Map> getHoldings(String mainEntityUri, Connection connection) throws SQLException, IOException {
        String sql = """
                SELECT
                	entities.entity
                FROM
                	referenced_uris LEFT JOIN entities ON referenced_uris.entity_id = entities.id
                WHERE
                	referenced_uri = ?;
                """;

        List<Map> items = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, mainEntityUri);
            statement.execute();
            try (ResultSet resultSet = statement.getResultSet()) {
                if (resultSet.next()) {
                    String data = resultSet.getString(1);
                    Map holdingMap = Storage.mapper.readValue(data, Map.class);
                    items.add(holdingMap);
                }
            }
        }
        return items;
    }

    private static String jsltFolioLookup(Object node, String JSLTKey, Map<String, String> lookupMap) {
        if (node instanceof Map) {
            Map map = (Map) node;

            if (map.containsKey(JSLTKey)) {
                return lookupMap.get( (String) map.get(JSLTKey) );
            }

            String removedKey = null;
            String guid = null;
            Iterator it = map.keySet().iterator();
            while (it.hasNext()) {
                String key = (String) it.next();
                String result = jsltFolioLookup(map.get(key), JSLTKey, lookupMap);
                if (result != null) {
                    guid = result;
                    it.remove();
                    removedKey = key;
                    //Storage.log(" ** REMOVING KEY: " + removedKey + " due to replacement with: " + guid);
                }
            }
            if (guid != null) {
                map.put(removedKey, guid);
                //Storage.log(" ** RE-ADDING KEY: " + removedKey + " with value: " + guid);
            }

        } else if (node instanceof List) {
            List list = (List) node;
            String guid = null;
            Iterator it =  list.iterator();
            while (it.hasNext()) {
                Object element = it.next();

                String result = jsltFolioLookup(element, JSLTKey, lookupMap);
                if (result != null) {
                    guid = result;
                    it.remove();
                }
            }
            if (guid != null) {
                list.add(guid);
            }
        }

        return null;
    }

    public static class ExposedDecodeFunction implements Function {
        public String getName() {
            return "urldecode";
        }

        public int getMinArguments() {
            return 1;
        }

        public int getMaxArguments() {
            return 1;
        }

        public JsonNode call(JsonNode input, JsonNode[] params) {
            String encoded = params[0].asText();
            return new TextNode(URLDecoder.decode(encoded, StandardCharsets.UTF_8));
        }
    }

    public static Map formatForFolio(Map originalRootHolding, boolean includeHoldings, Connection connection) throws SQLException, IOException {

        Map originalMainEntity = (Map) originalRootHolding.get("itemOf");

        // Add @reverse.itemOf to a copy of the original mainEntity (we don't want this going in circles)
        Map mainEntityWithReverse = new HashMap();
        mainEntityWithReverse.putAll(originalMainEntity);
        List reverseItemOfList = new ArrayList();
        mainEntityWithReverse.put("@reverse", reverseItemOfList);

        List<Map> allLibrisHoldings = getHoldings( (String) originalMainEntity.get("@id"), connection);
        List<Map> folioHoldings = new ArrayList<>(allLibrisHoldings.size());

        for (Map item : allLibrisHoldings) {
            Map originalItem = new HashMap();
            originalItem.putAll(item);
            reverseItemOfList.add(originalItem);

            // embed the instance, to make instance-info available during JSLT-transform.
            //item.put("itemOf", originalMainEntity);
            Records.embellishWithLocalData(item, new HashSet<>(), connection);

            //Storage.log(" CONVERTING ITEM, WITH INPUT LIKE SO:\n" + Storage.mapper.writeValueAsString(item) + "\n-----");

            JsonNode holdingsJsonNodeOriginal = Storage.mapper.valueToTree(item);
            JsonNode holdingsJsonNodeTransformed = holdingJSLT.apply(holdingsJsonNodeOriginal);
            Map folioHolding = Storage.mapper.treeToValue(holdingsJsonNodeTransformed, Map.class);

            List<Map> folioItems = new ArrayList<>();
            if (item.containsKey("hasComponent")) {
                JsonNode itemsJsonNodeTransformed = itemsJSLT.apply(holdingsJsonNodeOriginal);
                //Storage.log(Storage.mapper.writeValueAsString(itemsJsonNodeTransformed));
                folioItems.addAll(Storage.mapper.treeToValue(itemsJsonNodeTransformed, List.class));
                if (folioHolding != null) // We may have chosen (in jslt) to not make a holding.
                    folioHolding.put("items", folioItems);
            }

            if (folioHolding != null) // We may have chosen (in jslt) to not make a holding.
                folioHoldings.add( folioHolding );
        }
        jsltFolioLookups(folioHoldings);

        //Storage.log("To convert instance, should contain reverse itemOfs:\n" + Storage.mapper.writeValueAsString(mainEntityWithReverse));
        JsonNode instanceJsonNodeOriginal = Storage.mapper.valueToTree(mainEntityWithReverse);
        JsonNode instanceJsonNodeTransformed = instanceJSLT.apply(instanceJsonNodeOriginal);
        Map jsltModifiedInstance = Storage.mapper.treeToValue(instanceJsonNodeTransformed, Map.class);
        jsltFolioLookups(jsltModifiedInstance);

        Map converted = new HashMap();
        converted.put("instance", jsltModifiedInstance);

        // No holdings? Empty list, not null!
        if (folioHoldings == null)
            folioHoldings = new ArrayList();

        if (includeHoldings && !folioHoldings.isEmpty())
            converted.put("holdingsRecords", folioHoldings);
        else
            converted.remove("holdingsRecords"); // should be a NOP, but to be sure.

        // instance relations
        if (jsltModifiedInstance.containsKey("succeedingTitles") || jsltModifiedInstance.containsKey("precedingTitles")) {
            Map instanceRelations = new HashMap();
            if (jsltModifiedInstance.containsKey("succeedingTitles")) {
                instanceRelations.put("succeedingTitles", jsltModifiedInstance.get("succeedingTitles"));
            }
            if (jsltModifiedInstance.containsKey("precedingTitles")) {
                instanceRelations.put("precedingTitles", jsltModifiedInstance.get("precedingTitles"));
            }
            converted.put("instanceRelations", instanceRelations);
        }

        jsltModifiedInstance.remove("precedingTitles");
        jsltModifiedInstance.remove("succeedingTitles");

        //Storage.log(" ** CONVERTED INTO: " + converted);

        return converted;
    }
}
