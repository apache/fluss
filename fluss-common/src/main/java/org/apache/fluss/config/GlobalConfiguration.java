/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.config;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.provider.ConfigProviders;
import org.apache.fluss.exception.IllegalConfigurationException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;

/* This file is based on source code of Apache Flink Project (https://flink.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * Global configuration object for Fluss. Similar to Java properties configuration objects it
 * includes key-value pairs which represent the framework's configuration.
 */
@Internal
public class GlobalConfiguration {

    static final ConfigOption<String> SERVER_CONFIG_FILE =
            ConfigBuilder.key("configFile").stringType().noDefaultValue();

    private static final Logger LOG = LoggerFactory.getLogger(GlobalConfiguration.class);

    public static final String FLUSS_CONF_FILENAME = "server.yaml";

    // --------------------------------------------------------------------------------------------

    private GlobalConfiguration() {}

    /**
     * Load the configuration files from the config file specified by key {@link
     * #SERVER_CONFIG_FILE} in {@code dynamicProperties}. If no config file is specified, it'll load
     * the configuration from the specified {@code defaultConfigDir}.
     *
     * <p>If the {@code dynamicProperties} is not null, then it is added to the loaded
     * configuration.
     *
     * @param defaultConfigDir directory to load the configuration from when no config file is
     *     specified in the dynamic properties
     * @param dynamicProperties configuration file containing the dynamic properties. Null if none.
     * @return The configuration loaded from the given configuration directory
     */
    public static Configuration loadConfiguration(
            final String defaultConfigDir, @Nullable final Configuration dynamicProperties) {

        File yamlConfigFile = null;

        // first, try to get the config file name from the dynamic properties
        // user passed
        if (dynamicProperties != null && dynamicProperties.contains(SERVER_CONFIG_FILE)) {
            // get the config file name passed by user
            String configFileName = dynamicProperties.getString(SERVER_CONFIG_FILE);
            dynamicProperties.removeConfig(SERVER_CONFIG_FILE);
            yamlConfigFile = new File(configFileName);
            if (!yamlConfigFile.exists() && !yamlConfigFile.isFile()) {
                throw new IllegalConfigurationException(
                        "The given configuration file name '"
                                + configFileName
                                + "' ("
                                + yamlConfigFile.getAbsolutePath()
                                + ") does not describe an existing file.");
            }
        }

        if (yamlConfigFile == null) {
            // try to load from the default conf dir
            if (defaultConfigDir == null) {
                throw new IllegalArgumentException(
                        "Given configuration directory is null, cannot load configuration");
            }
            final File confDirFile = new File(defaultConfigDir);
            if (!(confDirFile.exists())) {
                throw new IllegalConfigurationException(
                        "The given configuration directory name '"
                                + defaultConfigDir
                                + "' ("
                                + confDirFile.getAbsolutePath()
                                + ") does not describe an existing directory.");
            }
            // get Fluss yaml configuration file from dir
            yamlConfigFile = new File(confDirFile, FLUSS_CONF_FILENAME);
        }

        Configuration configuration = loadYAMLResource(yamlConfigFile);

        logConfiguration("Loading", configuration);

        if (dynamicProperties != null) {
            logConfiguration("Loading dynamic", dynamicProperties);
            configuration.addAll(dynamicProperties);
        }

        // resolve ${provider:...} markers after merging, so the logs above show only markers
        ConfigProviders.resolve(configuration);

        return configuration;
    }

    private static void logConfiguration(String prefix, Configuration config) {
        config.confData.forEach(
                (key, value) ->
                        LOG.info(
                                "{} configuration property: {}={}",
                                prefix,
                                key,
                                ConfigurationUtils.hideSensitiveValue(key, value)));
    }

    /**
     * Loads a YAML-file of key-value pairs.
     *
     * <p>Colon and whitespace ": " separate key and value (one per line). Following YAML, a "#"
     * starts a comment only at the start of a line or after whitespace, so a value such as {@code
     * ab#cd} is read in full while {@code value # note} reads as {@code value}. Single- and
     * double-quoted values are unquoted. A line that is not a readable key-value pair fails with an
     * error naming the file and line instead of being skipped.
     *
     * <p>Example:
     *
     * <pre>
     * coordinator.rpc.address: localhost # network address for communication with the coordinator server
     * coordinator.rpc.port   : 6123      # network port to connect to for communication with the coordinator server
     * </pre>
     *
     * <p>This does not span the whole YAML specification, but only the *syntax* of simple YAML
     * key-value pairs (see issue #113 on GitHub). If at any point in time, there is a need to go
     * beyond simple key-value pairs syntax compatibility will allow to introduce a YAML parser
     * library.
     *
     * @param file the YAML file to read from
     * @see <a href="http://www.yaml.org/spec/1.2/spec.html">YAML 1.2 specification</a>
     */
    private static Configuration loadYAMLResource(File file) {
        final Configuration config = new Configuration();

        try (BufferedReader reader =
                new BufferedReader(new InputStreamReader(new FileInputStream(file)))) {

            String line;
            int lineNo = 0;
            while ((line = reader.readLine()) != null) {
                lineNo++;
                String conf = line.trim();
                if (conf.isEmpty() || conf.startsWith("#")) {
                    continue;
                }

                int separator = conf.indexOf(": ");
                if (separator < 0) {
                    throw parseError(
                            file,
                            lineNo,
                            null,
                            "Line is not a key-value pair (missing space after ':'?)");
                }

                String key = conf.substring(0, separator).trim();
                if (key.isEmpty() || containsWhitespace(key) || key.contains(":")) {
                    throw parseError(
                            file, lineNo, null, "Key was empty or contained whitespace or ':'");
                }

                String rawValue = conf.substring(separator + 2).trim();
                config.setString(key, parseValue(file, lineNo, key, rawValue));
            }
        } catch (IOException e) {
            throw new RuntimeException("Error parsing YAML configuration.", e);
        }

        return config;
    }

    private static String parseValue(File file, int lineNo, String key, String rawValue) {
        if (rawValue.isEmpty() || rawValue.startsWith("#")) {
            throw parseError(file, lineNo, key, "Value was empty");
        }
        char first = rawValue.charAt(0);
        if (first == '"' || first == '\'') {
            return parseQuotedValue(file, lineNo, key, rawValue, first);
        }
        // A plain YAML scalar ends at a comment, which must follow whitespace;
        // a '#' inside the value itself is content and is kept.
        String value = rawValue;
        for (int i = 1; i < rawValue.length(); i++) {
            if (rawValue.charAt(i) == '#'
                    && (rawValue.charAt(i - 1) == ' ' || rawValue.charAt(i - 1) == '\t')) {
                value = rawValue.substring(0, i).trim();
                break;
            }
        }
        if (value.contains(": ")) {
            throw parseError(
                    file,
                    lineNo,
                    key,
                    "Plain value contained ': ', quote the value to use it literally");
        }
        return value;
    }

    private static String parseQuotedValue(
            File file, int lineNo, String key, String rawValue, char quote) {
        StringBuilder value = new StringBuilder();
        int i = 1;
        boolean closed = false;
        while (i < rawValue.length()) {
            char c = rawValue.charAt(i);
            if (quote == '"' && c == '\\') {
                i = appendEscape(file, lineNo, key, rawValue, i, value);
            } else if (c == quote) {
                if (quote == '\'' && i + 1 < rawValue.length() && rawValue.charAt(i + 1) == '\'') {
                    value.append('\'');
                    i += 2;
                } else {
                    closed = true;
                    i++;
                    break;
                }
            } else {
                value.append(c);
                i++;
            }
        }
        if (!closed) {
            throw parseError(file, lineNo, key, "Quoted value was not terminated");
        }
        String rest = rawValue.substring(i).trim();
        if (!rest.isEmpty() && !rest.startsWith("#")) {
            throw parseError(file, lineNo, key, "Unexpected content after quoted value");
        }
        return value.toString();
    }

    private static int appendEscape(
            File file, int lineNo, String key, String rawValue, int slash, StringBuilder value) {
        if (slash + 1 >= rawValue.length()) {
            throw parseError(file, lineNo, key, "Quoted value was not terminated");
        }
        char escaped = rawValue.charAt(slash + 1);
        switch (escaped) {
            case 'n':
                value.append('\n');
                return slash + 2;
            case 't':
                value.append('\t');
                return slash + 2;
            case 'r':
                value.append('\r');
                return slash + 2;
            case 'b':
                value.append('\b');
                return slash + 2;
            case 'f':
                value.append('\f');
                return slash + 2;
            case '"':
            case '\\':
            case '/':
                value.append(escaped);
                return slash + 2;
            case 'u':
                if (slash + 5 >= rawValue.length()) {
                    throw parseError(file, lineNo, key, "Invalid unicode escape in quoted value");
                }
                String hex = rawValue.substring(slash + 2, slash + 6);
                for (int j = 0; j < hex.length(); j++) {
                    if (Character.digit(hex.charAt(j), 16) < 0) {
                        throw parseError(
                                file, lineNo, key, "Invalid unicode escape in quoted value");
                    }
                }
                value.append((char) Integer.parseInt(hex, 16));
                return slash + 6;
            default:
                throw parseError(file, lineNo, key, "Invalid escape in quoted value");
        }
    }

    private static boolean containsWhitespace(String key) {
        for (int i = 0; i < key.length(); i++) {
            if (Character.isWhitespace(key.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    // Never echo the line itself: it may hold a secret value.
    private static IllegalConfigurationException parseError(
            File file, int lineNo, @Nullable String key, String reason) {
        return new IllegalConfigurationException(
                "Error parsing configuration file "
                        + file
                        + ":"
                        + lineNo
                        + (key == null ? "" : " (key '" + key + "')")
                        + ": "
                        + reason);
    }
}
