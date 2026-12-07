/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.metadata.kafka.partition;

import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Type;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Recursive-descent parser. Each expression is bound as soon as its arguments are known. */
final class PartitionMappingParser {
    private static final int MAX_DEPTH = 64;

    private final String input;
    private final KafkaPartitionFunctionRegistry registry;
    private final KafkaValueConversionType valueType;
    private final ZoneId zone;
    private int cursor;
    private int start;
    private Token token;
    private String value;

    PartitionMappingParser(
            String input,
            KafkaPartitionFunctionRegistry registry,
            KafkaValueConversionType valueType,
            ZoneId zone) {
        this.input = input;
        this.registry = registry;
        this.valueType = valueType;
        this.zone = zone;
        next();
    }

    Map<String, KafkaPartitionExpression> parse() {
        Map<String, KafkaPartitionExpression> result = new LinkedHashMap<>();
        do {
            String column = take(Token.IDENTIFIER);
            take(Token.EQUALS);
            if (result.put(column, expression(0)) != null) {
                throw error("Duplicate partition mapping for '" + column + "'");
            }
        } while (consume(Token.SEMICOLON) && token != Token.END);
        take(Token.END);
        return result;
    }

    private KafkaPartitionExpression expression(int depth) {
        if (depth > MAX_DEPTH) {
            throw error("Partition expression exceeds nesting limit of " + MAX_DEPTH);
        }
        if (token == Token.STRING) {
            return new KafkaPartitionExpression(take(Token.STRING), Type.STRING);
        }
        if (token == Token.INTEGER) {
            long number;
            try {
                number = Long.parseLong(value);
            } catch (NumberFormatException e) {
                throw error("Integer literal out of range");
            }
            next();
            if (number >= Integer.MIN_VALUE && number <= Integer.MAX_VALUE) {
                return new KafkaPartitionExpression((int) number, Type.INT);
            }
            return new KafkaPartitionExpression(number, Type.BIGINT);
        }
        String name = take(Token.IDENTIFIER);
        if ("null".equals(name)) {
            return new KafkaPartitionExpression(null, Type.NULL);
        }
        if (consume(Token.DOT)) {
            name += "." + take(Token.IDENTIFIER);
        }
        boolean isCall = consume(Token.OPEN);
        List<KafkaPartitionExpression> args = new ArrayList<>();
        if (isCall && !consume(Token.CLOSE)) {
            do {
                args.add(expression(depth + 1));
            } while (consume(Token.COMMA));
            take(Token.CLOSE);
        }
        return registry.bind(name, Collections.unmodifiableList(args), isCall, valueType, zone);
    }

    private boolean consume(Token expected) {
        if (token != expected) {
            return false;
        }
        next();
        return true;
    }

    private String take(Token expected) {
        String current = value;
        if (!consume(expected)) {
            throw error("Expected " + expected + ", found " + token);
        }
        return current;
    }

    private void next() {
        while (cursor < input.length() && Character.isWhitespace(input.charAt(cursor))) {
            cursor++;
        }
        start = cursor;
        if (cursor == input.length()) {
            token = Token.END;
            return;
        }
        char ch = input.charAt(cursor++);
        switch (ch) {
            case '=':
                token = Token.EQUALS;
                return;
            case ';':
                token = Token.SEMICOLON;
                return;
            case ',':
                token = Token.COMMA;
                return;
            case '.':
                token = Token.DOT;
                return;
            case '(':
                token = Token.OPEN;
                return;
            case ')':
                token = Token.CLOSE;
                return;
            case '\'':
                token = Token.STRING;
                value = stringLiteral();
                return;
            default:
                if (ch == '_' || Character.isLetter(ch)) {
                    token = Token.IDENTIFIER;
                    while (cursor < input.length()
                            && (input.charAt(cursor) == '_'
                                    || Character.isLetterOrDigit(input.charAt(cursor)))) {
                        cursor++;
                    }
                } else if (Character.isDigit(ch) || ch == '-') {
                    token = Token.INTEGER;
                    while (cursor < input.length() && Character.isDigit(input.charAt(cursor))) {
                        cursor++;
                    }
                } else {
                    throw error("Unexpected character '" + ch + "'");
                }
                value = input.substring(start, cursor);
        }
    }

    private String stringLiteral() {
        StringBuilder result = new StringBuilder();
        while (cursor < input.length()) {
            char ch = input.charAt(cursor++);
            if (ch == '\'') {
                if (cursor == input.length() || input.charAt(cursor) != '\'') {
                    return result.toString();
                }
                cursor++;
            } else if (ch == '\\'
                    && cursor < input.length()
                    && (input.charAt(cursor) == '\'' || input.charAt(cursor) == '\\')) {
                ch = input.charAt(cursor++);
            }
            result.append(ch);
        }
        throw error("Unterminated string literal");
    }

    private InvalidTableException error(String message) {
        return new InvalidTableException(
                message + " at offset " + start + " in table.kafka.partition.mapping.");
    }

    private enum Token {
        IDENTIFIER,
        INTEGER,
        STRING,
        EQUALS,
        SEMICOLON,
        COMMA,
        DOT,
        OPEN,
        CLOSE,
        END
    }
}
