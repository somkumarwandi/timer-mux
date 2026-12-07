/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHivePartitionManager
{
    private static final HiveColumnHandle COLUMN = createBaseColumn("a", 0, HIVE_INT, INTEGER, REGULAR, Optional.empty());

    @Test
    public void testConstraintsAppliedInTurnConvergeWithinCompactionThreshold()
    {
        HivePartitionManager partitionManager = new HivePartitionManager(1, 2);
        // the intersection of the two constraints has three ranges, more than the compaction threshold
        TupleDomain<HiveColumnHandle> first = domain(range(0, 10), range(20, 30));
        TupleDomain<HiveColumnHandle> second = domain(range(5, 25), range(28, 40));
        TupleDomain<HiveColumnHandle> expected = domain(range(5, 10), range(20, 30));

        HiveTableHandle handle = new HiveTableHandle("schema", "table", ImmutableMap.of(), ImmutableList.of(), ImmutableList.of(COLUMN), Optional.empty());
        handle = applyConstraint(partitionManager, handle, first);
        handle = applyConstraint(partitionManager, handle, second);
        assertThat(handle.getCompactEffectivePredicate()).isEqualTo(expected);

        // applying either constraint again leaves the predicate unchanged
        assertThat(applyConstraint(partitionManager, handle, first).getCompactEffectivePredicate()).isEqualTo(expected);
        assertThat(applyConstraint(partitionManager, handle, second).getCompactEffectivePredicate()).isEqualTo(expected);
    }

    private static HiveTableHandle applyConstraint(HivePartitionManager partitionManager, HiveTableHandle handle, TupleDomain<HiveColumnHandle> predicate)
    {
        Constraint constraint = new Constraint(predicate.transformKeys(ColumnHandle.class::cast));
        // the metastore is not used for unpartitioned tables
        HivePartitionResult partitionResult = partitionManager.getPartitions(null, handle, constraint, SESSION);
        return partitionManager.applyPartitionResult(handle, partitionResult, constraint, partitionResult.getPrepared());
    }

    private static TupleDomain<HiveColumnHandle> domain(Range first, Range second)
    {
        return TupleDomain.withColumnDomains(ImmutableMap.of(COLUMN, Domain.create(ValueSet.ofRanges(first, second), false)));
    }

    private static Range range(long low, long high)
    {
        return Range.range(INTEGER, low, true, high, true);
    }
}
