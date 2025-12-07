// File: JsonPathFilter.java
package com.example.kafkaavrorest.util;

import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;

import java.util.Collection;

public class JsonPathFilter {

    private JsonPathFilter() {
        // Utility class
    }

    public static boolean matches(String json, String jsonPathExpression) {
        try {
            Object document = Configuration.defaultConfiguration().jsonProvider().parse(json);
            Object result = JsonPath.read(document, jsonPathExpression);

            if (result instanceof Boolean b) {
                return b;
            }
            if (result instanceof Collection<?> collection) {
                return !collection.isEmpty();
            }
            return result != null && !result.toString().isEmpty();
        } catch (Exception e) {
            // If JSONPath expression is invalid or doesn't match
            return false;
        }
    }
}
