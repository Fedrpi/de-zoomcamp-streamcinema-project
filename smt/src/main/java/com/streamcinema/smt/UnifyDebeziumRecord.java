package com.streamcinema.smt;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.Transformation;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kafka Connect SMT that normalises Debezium CDC events from Postgres and MongoDB
 * into a single schemaless format:
 *
 * {
 *   "op":     "c" | "u" | "d" | "r",
 *   "ts_ms":  <epoch ms>,
 *   "source": "<table or collection name>",
 *   "before": { ...fields... } | null,
 *   "after":  { ...fields... } | null
 * }
 *
 * Postgres: before/after are Structs  → converted to Maps.
 * MongoDB:  before/after are JSON strings → parsed; _id.$oid renamed to id.
 */
public class UnifyDebeziumRecord<R extends ConnectRecord<R>> implements Transformation<R> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public R apply(R record) {
        // Tombstone — pass through unchanged
        if (record.value() == null) {
            return record;
        }

        Struct value = (Struct) record.value();

        String op    = value.getString("op");
        Long   tsMs  = value.getInt64("ts_ms");
        String source = extractSourceName((Struct) value.get("source"));

        Map<String, Object> before = extractPayload(value, "before");
        Map<String, Object> after  = extractPayload(value, "after");

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("op",     op);
        result.put("ts_ms",  tsMs);
        result.put("source", source);
        result.put("before", before);
        result.put("after",  after);

        return record.newRecord(
            record.topic(), record.kafkaPartition(),
            record.keySchema(), record.key(),
            null, result,   // null schema → schemaless JSON
            record.timestamp()
        );
    }

    // Postgres source has field "table"; MongoDB has field "collection"
    private String extractSourceName(Struct source) {
        if (source == null) return "unknown";
        Schema schema = source.schema();
        if (schema.field("table") != null) {
            String v = source.getString("table");
            return v != null ? v : "unknown";
        }
        if (schema.field("collection") != null) {
            String v = source.getString("collection");
            return v != null ? v : "unknown";
        }
        return "unknown";
    }

    private Map<String, Object> extractPayload(Struct value, String fieldName) {
        if (value.schema().field(fieldName) == null) return null;
        Object fieldValue = value.get(fieldName);
        if (fieldValue == null) return null;

        if (fieldValue instanceof Struct) {
            // Postgres: Struct with typed fields
            return structToMap((Struct) fieldValue);
        }
        if (fieldValue instanceof String) {
            // MongoDB: JSON string
            return parseMongoJson((String) fieldValue);
        }
        return null;
    }

    private Map<String, Object> structToMap(Struct struct) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (Field f : struct.schema().fields()) {
            Object v = struct.get(f);
            if (v instanceof Struct) {
                map.put(f.name(), structToMap((Struct) v));
            } else if (v instanceof java.math.BigDecimal) {
                // JsonConverter cannot serialise BigDecimal without schema;
                // emit as plain string so downstream Spark parses it correctly.
                map.put(f.name(), v.toString());
            } else {
                map.put(f.name(), v);
            }
        }
        return map;
    }

    private Map<String, Object> parseMongoJson(String json) {
        try {
            Map<String, Object> map = MAPPER.readValue(
                json, new TypeReference<LinkedHashMap<String, Object>>() {}
            );
            normalizeMongoId(map);
            return map;
        } catch (Exception e) {
            return Collections.singletonMap("_raw", json);
        }
    }

    // {"_id": {"$oid": "abc..."}} → {"id": "abc..."}
    private void normalizeMongoId(Map<String, Object> map) {
        Object id = map.remove("_id");
        if (id instanceof Map) {
            Object oid = ((Map<?, ?>) id).get("$oid");
            map.put("id", oid != null ? oid.toString() : id.toString());
        } else if (id != null) {
            map.put("id", id.toString());
        }
    }

    @Override public ConfigDef config()                          { return new ConfigDef(); }
    @Override public void    configure(Map<String, ?> configs)  {}
    @Override public void    close()                            {}
}
