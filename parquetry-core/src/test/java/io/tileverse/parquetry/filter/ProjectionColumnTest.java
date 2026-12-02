/*
 * (c) Copyright 2026 Multiversio LLC. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.tileverse.parquetry.filter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Optional;
import java.util.OptionalInt;

import org.junit.jupiter.api.Test;

import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;

class ProjectionColumnTest {

    @Test
    void sourcesExposeNameAndSource() {
        ColumnPath count = ColumnPath.of("count");
        ColumnPath n = ColumnPath.of("n");
        assertThat(new Projection.Column.Physical(count, n).name()).isEqualTo(count);
        assertThat(new Projection.Column.Physical(count, n).source()).isEqualTo(n);
        assertThat(new Projection.Column.Constant(ColumnPath.of("label"), new Value.StringVal("x")).name())
                .isEqualTo(ColumnPath.of("label"));
        Projection.Column.Promoted promoted =
                new Projection.Column.Promoted(ColumnPath.of("big"), n, PrimitiveKind.INT64);
        assertThat(promoted.target()).isEqualTo(PrimitiveKind.INT64);
        assertThat(promoted.source()).isEqualTo(n);
        Projection.Column.Null nullColumn =
                new Projection.Column.Null(ColumnPath.of("label"), new Value.StringVal("x"));
        assertThat(nullColumn.name()).isEqualTo(ColumnPath.of("label"));
        assertThat(nullColumn.typeOf()).isEqualTo(new Value.StringVal("x"));
        Projection.Column.RowPosition rowPosition = new Projection.Column.RowPosition(ColumnPath.of("_row_id"), 1000L);
        assertThat(rowPosition.name()).isEqualTo(ColumnPath.of("_row_id"));
        assertThat(rowPosition.firstRowId()).isEqualTo(1000L);
    }

    @Test
    void nullChecksHold() {
        ColumnPath n = ColumnPath.of("n");
        ColumnPath x = ColumnPath.of("x");
        assertThatThrownBy(() -> new Projection.Column.Physical(null, n)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Projection.Column.Constant(x, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Projection.Column.Promoted(x, n, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Projection.Column.Null(x, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Projection.Column.RowPosition(null, 0L)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void absentNameIsTopLevel() {
        ColumnPath nested = ColumnPath.of("s", "a");
        SchemaNode.Primitive type = int32(Repetition.OPTIONAL);

        assertThatThrownBy(() -> new Projection.Column.Absent(nested, type))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("s.a");
    }

    @Test
    void absentTypeIsNotRepeated() {
        ColumnPath name = ColumnPath.of("x");
        SchemaNode.Primitive type = int32(Repetition.REPEATED);

        assertThatThrownBy(() -> new Projection.Column.Absent(name, type))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("repeated");
    }

    private static SchemaNode.Primitive int32(Repetition repetition) {
        return new SchemaNode.Primitive("x", repetition, PrimitiveKind.INT32, OptionalInt.empty(), Optional.empty(), 1);
    }
}
