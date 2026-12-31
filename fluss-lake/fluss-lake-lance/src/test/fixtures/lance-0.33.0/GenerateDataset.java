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

import com.lancedb.lance.Dataset;
import com.lancedb.lance.Fragment;
import com.lancedb.lance.FragmentMetadata;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.operation.Append;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Generates the one-row upgrade fixture using the 0.33.0 Java SDK, not the SDK under test. Run
 * once with Java 11 from the module directory on a platform supported by 0.33.0:
 *
 * <pre>
 * java --add-opens=java.base/java.nio=ALL-UNNAMED -cp /path/to/old-shaded-fluss-lake-lance.jar \
 *   src/test/fixtures/lance-0.33.0/GenerateDataset.java /tmp/lance-0.33.0
 * </pre>
 *
 * Copy the generated directory to src/test/resources/golden/. File names and transaction times are
 * assigned by Lance; the schema, rows and Fluss snapshot properties are fixed.
 */
class GenerateDataset {
    /** Writes the dataset at the supplied path, which must not already exist. */
    public static void main(String[] args) throws Exception {
        String uri = args[0];
        Field id = Field.nullable("id", new ArrowType.Int(32, true));
        Field element =
                Field.nullable("element", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        Field embedding =
                new Field(
                        "embedding",
                        FieldType.nullable(new ArrowType.FixedSizeList(2)),
                        Collections.singletonList(element));
        Schema schema = new Schema(Arrays.asList(id, embedding));
        WriteParams params = new WriteParams.Builder().build();
        try (RootAllocator allocator = new RootAllocator();
                Dataset dataset = Dataset.create(allocator, uri, schema, params);
                VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            root.allocateNew();
            ((IntVector) root.getVector("id")).setSafe(0, 1);
            FixedSizeListVector list = (FixedSizeListVector) root.getVector("embedding");
            list.setNotNull(0);
            Float4Vector values = (Float4Vector) list.getDataVector();
            values.setSafe(0, 1.0f);
            values.setSafe(1, -1.0f);
            root.setRowCount(1);

            List<FragmentMetadata> fragments = Fragment.create(uri, allocator, root, params);
            Map<String, String> properties = new HashMap<>();
            properties.put("commit-user", "__fluss_lake_tiering");
            properties.put("fluss-offsets", "offsets-legacy");
            dataset.newTransactionBuilder()
                    .operation(Append.builder().fragments(fragments).build())
                    .transactionProperties(properties)
                    .build()
                    .commit()
                    .close();
        }
    }
}
