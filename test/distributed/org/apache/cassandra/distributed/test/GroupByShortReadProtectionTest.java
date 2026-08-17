/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.Iterator;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;

import static com.google.common.collect.Iterators.toArray;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.junit.Assert.assertEquals;

public class GroupByShortReadProtectionTest extends TestBaseImpl
{
    @Test
    public void testPartialCrossReplicaDeletions() throws IOException
    {
        try (Cluster cluster = init(Cluster.build()
                                           .withNodes(3)
                                           .withConfig(config -> config.set("hinted_handoff_enabled", false))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH read_repair='NONE'"));

            String insert = withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 0");
            for (int pk = 0; pk < 15; pk++)
                for (int ck = 0; ck < 6; ck++)
                    cluster.coordinator(1).execute(insert, ALL, pk, ck, 1);

            String delete = withKeyspace("DELETE FROM %s.tbl USING TIMESTAMP 1 WHERE pk = ? AND ck = ?");
            for (int pk = 0; pk < 5; pk++)
            {
                for (int ck = 0; ck < 6; ck += 2)
                    cluster.get(1).executeInternal(delete, pk, ck);
                for (int ck = 1; ck < 6; ck += 2)
                    cluster.get(2).executeInternal(delete, pk, ck);
            }

            String query = withKeyspace("SELECT pk, count(*) FROM %s.tbl GROUP BY pk LIMIT 5");
            assertCompleteGroups(cluster.coordinator(1).execute(query, ALL));

            for (int pageSize : new int[]{ 1, 2, 3, 5, 6, 10 })
            {
                Iterator<Object[]> rows = cluster.coordinator(1).executeWithPaging(query, ALL, pageSize);
                assertCompleteGroups(toArray(rows, Object[].class));
            }
        }
    }

    private static void assertCompleteGroups(Object[][] rows)
    {
        assertEquals(5, rows.length);
        for (Object[] row : rows)
            assertEquals(6L, row[1]);
    }
}
