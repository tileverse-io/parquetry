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
package io.tileverse.parquetry.internal.read;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.IntUnaryOperator;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.tileverse.parquetry.data.Compression;
import io.tileverse.parquetry.data.ParquetFileWriter;
import io.tileverse.parquetry.data.WriteOptions;
import io.tileverse.parquetry.data.WriteOptions.EncodingPolicy;
import io.tileverse.parquetry.data.WriteOptions.RowGroupSize;
import io.tileverse.parquetry.filter.RowRanges;
import io.tileverse.parquetry.filter.RowRanges.Range;
import io.tileverse.parquetry.format.ColumnChunk;
import io.tileverse.parquetry.format.ColumnIndex;
import io.tileverse.parquetry.format.ColumnMetaData;
import io.tileverse.parquetry.format.DictionaryPageHeader;
import io.tileverse.parquetry.format.Encoding;
import io.tileverse.parquetry.format.EncodingStats;
import io.tileverse.parquetry.format.FileMetaData;
import io.tileverse.parquetry.format.MalformedFileException;
import io.tileverse.parquetry.format.OffsetIndex;
import io.tileverse.parquetry.format.PageHeader;
import io.tileverse.parquetry.format.PageLocation;
import io.tileverse.parquetry.format.PageType;
import io.tileverse.parquetry.format.ParquetFormat;
import io.tileverse.parquetry.format.RowGroup;
import io.tileverse.parquetry.internal.filter.LearnedPages;
import io.tileverse.parquetry.internal.filter.PageIndex;
import io.tileverse.parquetry.internal.filter.bloom.SplitBlockBloomFilter;
import io.tileverse.parquetry.internal.footer.ChunkMeta;
import io.tileverse.parquetry.internal.read.page.DataPageRun;
import io.tileverse.parquetry.internal.read.page.MemorySegmentInputStream;
import io.tileverse.parquetry.internal.write.WriteFixtures;
import io.tileverse.parquetry.io.ByteRangeSource;
import io.tileverse.parquetry.io.SegmentPool;
import io.tileverse.parquetry.observe.FetchAccumulator;
import io.tileverse.parquetry.schema.ColumnPath;
import io.tileverse.parquetry.schema.ParquetSchema;
import io.tileverse.parquetry.schema.PrimitiveKind;
import io.tileverse.parquetry.schema.Repetition;
import io.tileverse.parquetry.schema.SchemaNode;
import io.tileverse.parquetry.testsupport.FooterRewrite;

/**
 * Plan-level behavior of {@link RowGroupFetcher#planFor(RowGroupSurvivor, Optional)} against a real multi-page file: a
 * present row mask narrows each column to the byte runs of its surviving pages plus the dictionary prefix, an absent
 * mask plans whole chunks, and every shape the mask cannot be trusted for falls back to the whole chunk. A surviving
 * page known not to use the dictionary changes what the plan does with the prefix. Learned encodings leave it out, and
 * the count of dictionary-encoded pages in the footer leaves it to be read on demand.
 *
 * <p>The fixture holds one row group of two long columns split into twenty pages each. Column {@code a} is written
 * {@code PLAIN} and has no dictionary page; column {@code b} is written dictionary-encoded, which puts a dictionary
 * page ahead of its first data page. A plan holds exactly the planned ranges, hence each surviving run stays visible as
 * its own unit.
 */
class PageNarrowedPlanTest {

    private static final ColumnPath A = ColumnPath.of("a");
    private static final ColumnPath B = ColumnPath.of("b");
    private static final int ROW_COUNT = 2_000;
    private static final int PAGE_VALUE_LIMIT = 100;
    private static final int PAGE_COUNT = ROW_COUNT / PAGE_VALUE_LIMIT;
    private static final int LAST_PAGE = PAGE_COUNT - 1;
    private static final int DEAD_MIDDLE_PAGE = PAGE_COUNT / 2;

    private static final ParquetSchema SCHEMA = twoLongColumnsSchema();

    @TempDir
    static Path tempDir;

    private static Path file;

    @BeforeAll
    static void writeFixtureFile() throws IOException {
        file = writeTwentyPagesPerColumn();
    }

    @Test
    void maskAbsentPlansWholeChunks() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);

            FetchPlan plan = fixture.plan(Optional.empty());

            assertWholeChunk(plan, fixture.meta(A), A);
            assertWholeChunk(plan, fixture.meta(B), B);
            assertThat(plan.requestedBytes())
                    .as("a whole-chunk plan reads every byte of both chunks and nothing else")
                    .isEqualTo(fixture.meta(A).totalCompressedSize()
                            + fixture.meta(B).totalCompressedSize());
        }
    }

    @Test
    void maskNarrowsToSurvivingRunsPlusDictionaryPrefixWhenPresent() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            assertThat(fixture.pageIndex(A).locations()).hasSize(PAGE_COUNT);
            assertThat(fixture.pageIndex(B).locations()).hasSize(PAGE_COUNT);

            FetchPlan whole = fixture.plan(Optional.empty());
            FetchPlan narrowed = fixture.plan(Optional.of(fixture.maskOver(firstAndLastRows())));

            assertThat(narrowed.requestedBytes())
                    .as("skipping eighteen of twenty pages per column must read fewer bytes")
                    .isLessThan(whole.requestedBytes());
            for (ColumnPath path : List.of(A, B)) {
                List<PageLocation> pages = fixture.pageIndex(path).locations();
                assertPageFetched(narrowed, pages.get(0), path);
                assertPageFetched(narrowed, pages.get(LAST_PAGE), path);
                assertPageNotFetched(narrowed, pages.get(DEAD_MIDDLE_PAGE), path);
                assertThat(runOrdinals(narrowed, path))
                        .as("one run per surviving page, seeded with that page's offset-index ordinal, %s", path.dot())
                        .containsExactly(0, LAST_PAGE);
            }
            assertThat(unitsOf(narrowed, A).stream().anyMatch(FetchUnit::dictionaryPrefix))
                    .as("a PLAIN column's chunk starts at its first data page, leaving no prefix to fetch")
                    .isFalse();
            assertDictionaryPrefix(narrowed, fixture, B);
        }
    }

    @Test
    void allPagesSurvivingPlansExactlyTheWholeChunk() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);

            FetchPlan narrowed = fixture.plan(Optional.of(fixture.maskOver(RowRanges.all(ROW_COUNT))));

            assertThat(narrowed.units())
                    .as("with every page surviving the whole chunk IS the narrowed plan, trailing bytes included")
                    .isEqualTo(fixture.plan(Optional.empty()).units());
            assertThat(narrowed.unmasked()).as("a plan built with a mask").isFalse();
        }
    }

    @Test
    void columnMissingFromTheMaskFallsBackToItsWholeChunk() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            RowMask maskWithoutB = new RowMask(firstAndLastRows(), Map.of(A, fixture.pageIndex(A)));

            FetchPlan plan = fixture.plan(Optional.of(maskWithoutB));

            assertThat(runOrdinals(plan, A)).containsExactly(0, LAST_PAGE);
            assertWholeChunk(plan, fixture.meta(B), B);
        }
    }

    @Test
    void unsetDictionaryOffsetWithDataPageOffsetAtTheDictionaryPageStillYieldsThePrefix() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            long dictionaryPageOffset = fixture.meta(B).dictionaryPageOffset().orElseThrow();
            RowGroupSurvivor impalaShaped = fixture.survivorWithDataPageOffsetAtTheDictionaryPage(B);

            FetchPlan plan = fixture.fetcher().planFor(impalaShaped, Optional.of(fixture.maskOver(firstAndLastRows())));

            FetchUnit prefix = dictionaryPrefixOf(plan, B);
            assertThat(prefix.fileOffset())
                    .as("the prefix starts at the chunk's first byte even with dictionaryPageOffset unset")
                    .isEqualTo(dictionaryPageOffset);
            assertThat(prefix.length())
                    .isEqualTo(Math.toIntExact(
                            fixture.pageIndex(B).locations().get(0).offset() - dictionaryPageOffset));
        }
    }

    @Test
    void zeroSurvivingPagesForAColumnFailsLoud() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            RowRanges pastTheRowGroup = new RowRanges(List.of(new Range(ROW_COUNT + 10, ROW_COUNT + 20)));
            Optional<RowMask> contradictoryMask = Optional.of(fixture.maskOver(pastTheRowGroup));

            assertThatIllegalStateException()
                    .isThrownBy(() -> fixture.plan(contradictoryMask))
                    .withMessageContaining(A.dot())
                    .withMessageContaining("No surviving page");
        }
    }

    @Test
    void fetchingWithAColumnMissingFromThePlanFailsLoud() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            FetchPlan withoutB = fixture.planWithoutUnitsFor(B);

            assertThatIllegalStateException()
                    .isThrownBy(() -> fixture.fetcher().fetch(fixture.survivor(), withoutB, BudgetReservation.NONE))
                    .withMessageContaining(B.dot());
        }
    }

    @Test
    void dictionaryPrefixWhoseFirstPageIsADataPageFailsLoud() {
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            MemorySegment firstDataPage = fixture.readFirstDataPage(A, arena);
            List<DataPageRun> runs = List.of(new DataPageRun(firstDataPage, 0));
            DictionarySource prefixThatIsReallyADataPage = new DictionarySource.Prefix(firstDataPage);
            ChunkMeta meta = fixture.meta(A);

            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, SegmentPool.getDefault());

            assertThatThrownBy(() -> slicer.slice(prefixThatIsReallyADataPage, runs, meta, A))
                    .isInstanceOf(MalformedFileException.class)
                    .hasMessageContaining(A.dot())
                    .hasMessageContaining("DATA_PAGE");
        }
    }

    // a dictionary page declaring more uncompressed bytes than its codec produces is malformed, not decoded
    @Test
    void wrongDictionarySizeIsMalformed() {
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            MemorySegment lyingPage = withInflatedUncompressedSize(fixture.readDictionaryPrefix(B, arena), arena);
            List<DataPageRun> wholeChunk = List.of(new DataPageRun(lyingPage, 0));
            ChunkMeta meta = fixture.meta(B);
            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, SegmentPool.getDefault());
            DecodeBufferAllocator allocator = TestDecodeBuffers.ample();

            FetchedColumnChunk chunk = slicer.slice(new DictionarySource.FirstRun(), wholeChunk, meta, B);
            DictionaryPage page = chunk.dictionaryPage().orElseThrow();

            assertThatThrownBy(() -> page.decode(allocator))
                    .isInstanceOf(MalformedFileException.class)
                    .hasMessageContaining(B.dot())
                    .hasMessageContaining("declares");
        }
    }

    // the slice survives a decode ahead failing on the wrong size, and the reader of the page raises the failure
    @Test
    void wrongSizeFailsItsReaderAlone() {
        SegmentPool pool = SegmentPool.create();
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            DictionarySource lyingPage = new DictionarySource.Prefix(
                    withInflatedUncompressedSize(fixture.readDictionaryPrefix(B, arena), arena));
            List<DataPageRun> runs = List.of(new DataPageRun(fixture.readFirstDataPage(B, arena), 0));
            ChunkMeta meta = fixture.meta(B);
            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, pool);
            DecodeBufferAllocator allocator = TestDecodeBuffers.ample(pool);

            FetchedColumnChunk chunk = slicer.slice(lyingPage, runs, meta, B);
            DictionaryPage page = chunk.dictionaryPage().orElseThrow();

            assertThat(pool.stats().totalBorrows())
                    .as("the scratch of the decode ahead")
                    .isEqualTo(1L);
            assertThat(pool.stats().outstandingBorrows()).isZero();
            assertThatThrownBy(() -> page.decode(allocator))
                    .isInstanceOf(MalformedFileException.class)
                    .hasMessageContaining(B.dot())
                    .hasMessageContaining("declares");
            assertThat(pool.stats().outstandingBorrows()).isZero();
        } finally {
            pool.close();
        }
    }

    // a negative count fails the slice, whether or not a page reads the dictionary
    @Test
    void negativeDictionaryCountFails() {
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            DictionarySource lyingPage =
                    new DictionarySource.Prefix(withNegativeValueCount(fixture.readDictionaryPrefix(B, arena), arena));
            List<DataPageRun> runs = List.of(new DataPageRun(fixture.readFirstDataPage(B, arena), 0));
            ChunkMeta meta = fixture.meta(B);
            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, SegmentPool.getDefault());

            assertThatThrownBy(() -> slicer.slice(lyingPage, runs, meta, B))
                    .isInstanceOf(MalformedFileException.class)
                    .hasMessageContaining(B.dot())
                    .hasMessageContaining("negative value count");
        }
    }

    // The decode of the dictionary would allocate the declared bytes of native memory.
    @Test
    void oversizedDictionaryIsRefused() {
        int declared = 100 << 20;
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            DictionarySource oversized = new DictionarySource.Prefix(
                    withUncompressedSize(fixture.readDictionaryPrefix(B, arena), arena, size -> declared));
            List<DataPageRun> runs = List.of(new DataPageRun(fixture.readFirstDataPage(B, arena), 0));
            ChunkMeta meta = fixture.meta(B);
            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, SegmentPool.getDefault());

            assertThatThrownBy(() -> slicer.slice(oversized, runs, meta, B))
                    .isInstanceOf(MalformedFileException.class)
                    .hasMessageContaining("Column b dictionary page declares " + declared + " uncompressed bytes");
        }
    }

    @Test
    void slicingAColumnWithoutAnyFetchedDataPageFailsLoud() {
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            DictionarySource dictionaryPage = new DictionarySource.Prefix(fixture.readDictionaryPrefix(B, arena));

            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, SegmentPool.getDefault());

            assertThatIllegalStateException()
                    .isThrownBy(() -> slicer.slice(dictionaryPage, List.of(), fixture.meta(B), B))
                    .withMessageContaining(B.dot());
        }
    }

    // a run may start at any page, and a sniff would fail on a chunk declaring its dictionary page offset
    @Test
    void leftOutDictionaryIsNotSniffed() {
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            MemorySegment firstDataPage = fixture.readFirstDataPage(B, arena);
            List<DataPageRun> runs = List.of(new DataPageRun(firstDataPage, 0));
            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, SegmentPool.getDefault());

            FetchedColumnChunk chunk = slicer.slice(new DictionarySource.LeftOut(), runs, fixture.meta(B), B);

            assertThat(chunk.dictionaryPage()).isEmpty();
            assertThat(chunk.dataPageRuns().get(0).segment().byteSize()).isEqualTo(firstDataPage.byteSize());
        }
    }

    // a column left out of a fetch has no use, and its next whole chunk stays lazy
    @Test
    void leftOutColumnStaysLazy() {
        SegmentPool pool = SegmentPool.create();
        try (Arena arena = Arena.ofConfined();
                ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            List<DataPageRun> firstPage = List.of(new DataPageRun(fixture.readFirstDataPage(B, arena), 0));
            List<DataPageRun> wholeChunk = List.of(new DataPageRun(fixture.readDictionaryPrefix(B, arena), 0));
            ChunkMeta meta = fixture.meta(B);
            ColumnChunkSlicer slicer = new ColumnChunkSlicer(SCHEMA, pool);

            slicer.slice(new DictionarySource.LeftOut(), firstPage, meta, B);
            slicer.slice(new DictionarySource.FirstRun(), wholeChunk, meta, B);

            assertThat(pool.stats().totalBorrows()).as("no decode ahead").isZero();
        } finally {
            pool.close();
        }
    }

    @Test
    void prefixViewIsReadOnly() {
        MemorySegment writable = MemorySegment.ofArray(new byte[1]);

        assertThat(new DictionarySource.Prefix(writable).bytes().isReadOnly()).isTrue();
    }

    @Test
    void onlyAPrefixWaitsOnDemand() {
        assertThatThrownBy(() -> new FetchUnit(A, 0, 1, 0, false, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(A.dot());
    }

    // The encodings of the surviving pages decide. A dictionary-encoded page out of the selection does not count.
    @Test
    void learnedPlainPagesLeaveItOut() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            PageIndex learned = fixture.learnedPagesOfB(page -> page < 2 ? Encoding.RLE_DICTIONARY : Encoding.PLAIN);

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(2, 4), learned)));

            assertThat(unitsOf(plan, B)).noneMatch(FetchUnit::dictionaryPrefix);
            assertThat(plan.dictionariesLeftOut()).containsExactly(B);
            assertThat(runOrdinals(plan, B)).containsExactly(2, 4);
        }
    }

    @Test
    void learnedDictionaryPageFetchesIt() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            PageIndex learned = fixture.learnedPagesOfB(page -> page == 4 ? Encoding.RLE_DICTIONARY : Encoding.PLAIN);

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(2, 4), learned)));

            assertDictionaryPrefix(plan, fixture, B);
            assertThat(dictionaryPrefixOf(plan, B).onDemand()).isFalse();
            assertThat(plan.dictionariesLeftOut()).isEmpty();
        }
    }

    @Test
    void pagesPastTheCountAskOnDemand() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.openCounting(source, 2);

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(4))));

            assertDictionaryPrefix(plan, fixture, B);
            assertThat(dictionaryPrefixOf(plan, B).onDemand()).isTrue();
            assertThat(plan.dictionariesLeftOut()).isEmpty();
        }
    }

    // the count k makes the pages from 0 to k - 1 dictionary-encoded, and page k is the first past them
    @Test
    void aPageAtTheCountAsksOnDemand() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.openCounting(source, 4);

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(4))));

            assertThat(dictionaryPrefixOf(plan, B).onDemand()).isTrue();
        }
    }

    @Test
    void aPageUnderTheCountFetchesIt() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.openCounting(source, 2);

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(1, 4))));

            assertDictionaryPrefix(plan, fixture, B);
            assertThat(dictionaryPrefixOf(plan, B).onDemand()).isFalse();
        }
    }

    // a corrupt footer can count more pages than the page index lists
    @Test
    void aCountPastThePagesFetchesIt() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.openWithStats(source, statsWith(PAGE_COUNT + 5, 1));

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(4))));

            assertThat(dictionaryPrefixOf(plan, B).onDemand()).isFalse();
        }
    }

    @Test
    void noCountFetchesIt() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            assertThat(fixture.meta(B).dictionaryEncodedPages()).isEmpty();

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(4))));

            assertDictionaryPrefix(plan, fixture, B);
            assertThat(dictionaryPrefixOf(plan, B).onDemand()).isFalse();
            assertThat(plan.dictionariesLeftOut()).isEmpty();
        }
    }

    @Test
    void aWholeChunkKeepsItsDictionary() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.openCounting(source, 0);
            PageIndex learned = fixture.learnedPagesOfB(page -> Encoding.PLAIN);
            RowRanges allRows = RowRanges.all(ROW_COUNT);

            FetchPlan byCount = fixture.plan(Optional.of(fixture.maskOver(allRows)));
            FetchPlan byEncodings = fixture.plan(Optional.of(fixture.maskOver(allRows, learned)));

            assertWholeChunk(byCount, fixture.meta(B), B);
            assertWholeChunk(byEncodings, fixture.meta(B), B);
            assertThat(byCount.dictionariesLeftOut()).isEmpty();
            assertThat(byEncodings.dictionariesLeftOut()).isEmpty();
        }
    }

    // The buffer and the budget see the same bytes with or without a count. The prefix opens this plan of one column.
    @Test
    void onDemandRoomStaysInTheBuffer() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture counted = Fixture.openCounting(source, 2);
            Fixture uncounted = Fixture.open(source);
            ParquetSchema onlyB = WriteFixtures.schemaOf(requiredLong(B.name()));
            RowGroupFetcher fetcher = TestFetchers.over(source, SCHEMA, onlyB, SegmentPool.getDefault());
            RowRanges onePage = rowsOfPages(4);

            FetchPlan onDemand = fetcher.planFor(counted.survivor(), Optional.of(counted.maskOver(onePage)));
            FetchPlan readAtOnce = fetcher.planFor(uncounted.survivor(), Optional.of(uncounted.maskOver(onePage)));

            assertThat(dictionaryPrefixOf(onDemand, B).onDemand()).isTrue();
            assertThat(onDemand.requestedBytes()).isEqualTo(readAtOnce.requestedBytes());
            assertThat(onDemand.spanBytes()).isEqualTo(readAtOnce.spanBytes());
        }
    }

    // The count alone would fetch the prefix for page 1. The entry records page 1 as PLAIN, and the entry decides.
    @Test
    void learnedEncodingsBeatTheCount() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.openCounting(source, 2);
            PageIndex learned = fixture.learnedPagesOfB(page -> Encoding.PLAIN);

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(1), learned)));

            assertThat(unitsOf(plan, B)).noneMatch(FetchUnit::dictionaryPrefix);
            assertThat(plan.dictionariesLeftOut()).containsExactly(B);
        }
    }

    // The count alone would leave the prefix unread for page 4. The entry records page 4 as using the dictionary.
    @Test
    void learnedPageBeatsTheCount() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.openCounting(source, 2);
            PageIndex learned = fixture.learnedPagesOfB(page -> Encoding.RLE_DICTIONARY);

            FetchPlan plan = fixture.plan(Optional.of(fixture.maskOver(rowsOfPages(4), learned)));

            assertThat(dictionaryPrefixOf(plan, B).onDemand()).isFalse();
        }
    }

    static Stream<Arguments> chunkStartsOutsideTheFile() {
        // each vector is the data page offset given to column a, which has no dictionary page and starts there
        return Stream.of(
                // before the first byte of the file
                Arguments.of(-1L),
                // near Long.MAX_VALUE, where adding the chunk size to the start overflows
                Arguments.of(Long.MAX_VALUE - 8));
    }

    @ParameterizedTest
    @MethodSource("chunkStartsOutsideTheFile")
    void chunkStartingOutsideTheFileFailsLoud(long dataPageOffset) {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            RowGroupSurvivor moved = fixture.survivorWithDataPageOffset(A, dataPageOffset);
            RowGroupFetcher fetcher = fixture.fetcher();
            Optional<RowMask> noMask = Optional.empty();

            assertThatThrownBy(() -> fetcher.planFor(moved, noMask))
                    .isInstanceOf(MalformedFileException.class)
                    .hasMessageContaining(A.dot())
                    .hasMessageContaining("from offset " + dataPageOffset + ", outside the " + source.size());
        }
    }

    @Test
    void chunkEndingPastTheFileFailsLoud() {
        try (ByteRangeSource source = ByteRangeSource.ofFile(file)) {
            Fixture fixture = Fixture.open(source);
            long lastByte = source.size() - 1;
            RowGroupSurvivor moved = fixture.survivorWithDataPageOffset(A, lastByte);
            RowGroupFetcher fetcher = fixture.fetcher();
            Optional<RowMask> noMask = Optional.empty();

            assertThatThrownBy(() -> fetcher.planFor(moved, noMask))
                    .isInstanceOf(MalformedFileException.class)
                    .hasMessageContaining(A.dot())
                    .hasMessageContaining("from offset " + lastByte + ", outside the " + source.size());
        }
    }

    // -------------------------------------------------------------------------
    // Assertions
    // -------------------------------------------------------------------------

    private static void assertWholeChunk(FetchPlan plan, ChunkMeta meta, ColumnPath path) {
        List<FetchUnit> units = unitsOf(plan, path);
        assertThat(units).as("whole-chunk column %s", path.dot()).hasSize(1);
        FetchUnit unit = units.get(0);
        assertThat(unit.dictionaryPrefix())
                .as("a whole-chunk column reaches its dictionary through the head of its single run, %s", path.dot())
                .isFalse();
        assertThat(unit.firstPageOrdinal()).isZero();
        assertThat(unit.length()).isEqualTo(meta.totalCompressedSize());
        assertThat(unit.fileOffset()).isEqualTo(meta.chunkStart());
    }

    private static void assertDictionaryPrefix(FetchPlan plan, Fixture fixture, ColumnPath path) {
        ChunkMeta meta = fixture.meta(path);
        assertThat(meta.dictionaryPageOffset())
                .as("the fixture's column %s must be dictionary-encoded for the prefix to exist", path.dot())
                .isPresent();
        FetchUnit prefix = dictionaryPrefixOf(plan, path);
        long firstDataPageOffset = fixture.pageIndex(path).locations().get(0).offset();
        assertThat(prefix.fileOffset()).isEqualTo(meta.chunkStart());
        assertThat(prefix.length()).isEqualTo(Math.toIntExact(firstDataPageOffset - meta.chunkStart()));
    }

    private static void assertPageFetched(FetchPlan plan, PageLocation page, ColumnPath path) {
        boolean covered = plan.units().stream()
                .anyMatch(unit ->
                        unit.fileOffset() <= page.offset() && pageEnd(page) <= unit.fileOffset() + unit.length());
        assertThat(covered)
                .as("surviving page at %s of column %s must be fetched whole", page.offset(), path.dot())
                .isTrue();
    }

    private static void assertPageNotFetched(FetchPlan plan, PageLocation page, ColumnPath path) {
        boolean touched = plan.units().stream()
                .anyMatch(
                        unit -> unit.fileOffset() < pageEnd(page) && page.offset() < unit.fileOffset() + unit.length());
        assertThat(touched)
                .as("skipped page at %s of column %s must not be read at all", page.offset(), path.dot())
                .isFalse();
    }

    private static long pageEnd(PageLocation page) {
        return page.offset() + page.compressedPageSize();
    }

    private static List<Integer> runOrdinals(FetchPlan plan, ColumnPath path) {
        List<Integer> ordinals = new ArrayList<>();
        for (FetchUnit unit : unitsOf(plan, path)) {
            if (!unit.dictionaryPrefix()) {
                ordinals.add(Integer.valueOf(unit.firstPageOrdinal()));
            }
        }
        return ordinals;
    }

    private static List<FetchUnit> unitsOf(FetchPlan plan, ColumnPath path) {
        return plan.units().stream().filter(unit -> unit.path().equals(path)).toList();
    }

    private static FetchUnit dictionaryPrefixOf(FetchPlan plan, ColumnPath path) {
        return unitsOf(plan, path).stream()
                .filter(FetchUnit::dictionaryPrefix)
                .findFirst()
                .orElseThrow();
    }

    // -------------------------------------------------------------------------
    // Fixture
    // -------------------------------------------------------------------------

    /** The fixture file's single row group, its chunk view, and a fetcher over it. */
    private record Fixture(ByteRangeSource source, RowGroup rowGroup, RowGroupChunks chunks, RowGroupFetcher fetcher) {

        static Fixture open(ByteRangeSource source) {
            return of(source, ParquetFormat.readFooter(source));
        }

        /** The fixture file with a footer giving {@code dictionaryEncodedPages} as the count for column {@code b}. */
        static Fixture openCounting(ByteRangeSource source, int dictionaryEncodedPages) {
            return openWithStats(source, statsWith(dictionaryEncodedPages, PAGE_COUNT - dictionaryEncodedPages));
        }

        /** The fixture file with a footer giving {@code stats} as the encoding statistics of column {@code b}. */
        static Fixture openWithStats(ByteRangeSource source, List<EncodingStats> stats) {
            FileMetaData footer = ParquetFormat.readFooter(source);
            return of(source, FooterRewrite.encodingStats(B, 0, stats).apply(footer));
        }

        private static Fixture of(ByteRangeSource source, FileMetaData footer) {
            RowGroup rowGroup = footer.rowGroups().get(0);
            RowGroupChunks chunks = TestRowGroupChunks.of(footer, 0, SCHEMA, indexLoader(source));
            RowGroupFetcher fetcher =
                    TestFetchers.over(source, SCHEMA, SCHEMA, SegmentPool.getDefault(), FetchAccumulator.NONE);
            return new Fixture(source, rowGroup, chunks, fetcher);
        }

        ChunkMeta meta(ColumnPath path) {
            return chunks.chunk(path).orElseThrow();
        }

        PageIndex pageIndex(ColumnPath path) {
            return chunks.pageLocations(path).orElseThrow();
        }

        RowGroupSurvivor survivor() {
            return RowGroupSurvivor.full(chunks);
        }

        FetchPlan plan(Optional<RowMask> mask) {
            return fetcher.planFor(survivor(), mask);
        }

        RowMask maskOver(RowRanges surviving) {
            return maskOver(surviving, pageIndex(B));
        }

        RowMask maskOver(RowRanges surviving, PageIndex pagesOfB) {
            return new RowMask(surviving, Map.of(A, pageIndex(A), B, pagesOfB));
        }

        /** The real pages of column {@code b}, learned with the encoding given by {@code encodingOf} for each page. */
        PageIndex learnedPagesOfB(IntFunction<Encoding> encodingOf) {
            ChunkMeta meta = meta(B);
            List<PageLocation> locations = pageIndex(B).locations();
            LearnedPages.Builder builder = LearnedPages.builder(PrimitiveKind.INT64, Optional.empty(), PAGE_COUNT);
            for (int page = 0; page < PAGE_COUNT; page++) {
                PageLocation location = locations.get(page);
                long offset = location.offset() - meta.chunkStart();
                int size = location.compressedPageSize();
                builder.add(
                        offset,
                        size,
                        location.firstRowIndex(),
                        PAGE_VALUE_LIMIT,
                        encodingOf.apply(page),
                        Optional.empty());
            }
            LearnedPages learned = builder.build();
            return PageIndex.learned(learned, meta, ROW_COUNT, PrimitiveKind.INT64, Optional.empty())
                    .orElseThrow();
        }

        /** A whole-chunk plan with every unit of {@code path} removed. The fetch must refuse to slice it. */
        FetchPlan planWithoutUnitsFor(ColumnPath path) {
            List<FetchUnit> kept = new ArrayList<>();
            for (FetchUnit unit : plan(Optional.empty()).units()) {
                if (!unit.path().equals(path)) {
                    kept.add(unit);
                }
            }
            return new FetchPlan(kept, Optional.empty(), Set.of(), Set.of());
        }

        /**
         * A survivor whose {@code path} column has its dictionary offset unset and its data-page offset moved onto the
         * dictionary page, the shape Impala and the Hadoop LZ4 fixtures write.
         */
        RowGroupSurvivor survivorWithDataPageOffsetAtTheDictionaryPage(ColumnPath path) {
            long dictionaryPageOffset = meta(path).dictionaryPageOffset().orElseThrow();
            return survivorWithDataPageOffset(path, dictionaryPageOffset);
        }

        /**
         * A survivor with the dictionary offset of {@code path} unset and its data-page offset moved to {@code offset}.
         */
        RowGroupSurvivor survivorWithDataPageOffset(ColumnPath path, long offset) {
            List<ColumnChunk> columns = new ArrayList<>(rowGroup.columns().size());
            for (ColumnChunk chunk : rowGroup.columns()) {
                ColumnMetaData meta = chunk.metaData().orElseThrow();
                boolean isTarget = ColumnPath.of(meta.pathInSchema()).equals(path);
                columns.add(isTarget ? withDataPageOffset(chunk, meta, offset) : chunk);
            }
            RowGroup moved = new RowGroup(
                    columns,
                    rowGroup.totalByteSize(),
                    rowGroup.numRows(),
                    rowGroup.sortingColumns(),
                    rowGroup.fileOffset(),
                    rowGroup.totalCompressedSize(),
                    rowGroup.ordinal());
            return RowGroupSurvivor.full(TestRowGroupChunks.of(moved, SCHEMA, indexLoader(source)));
        }

        /** Reads the bytes of {@code path}'s first data page (its header plus payload) into {@code arena}. */
        MemorySegment readFirstDataPage(ColumnPath path, Arena arena) {
            PageLocation first = pageIndex(path).locations().get(0);
            MemorySegment page = arena.allocate(first.compressedPageSize());
            source.readFully(first.offset(), page);
            return page.asReadOnly();
        }

        /** Reads the bytes between {@code path}'s chunk start and its first data page: the dictionary page. */
        MemorySegment readDictionaryPrefix(ColumnPath path, Arena arena) {
            long start = meta(path).chunkStart();
            long firstDataPageOffset = pageIndex(path).locations().get(0).offset();
            MemorySegment prefix = arena.allocate(firstDataPageOffset - start);
            source.readFully(start, prefix);
            return prefix.asReadOnly();
        }
    }

    /**
     * The dictionary page at the start of {@code prefix}, its header declaring one uncompressed byte more than it has.
     */
    private static MemorySegment withInflatedUncompressedSize(MemorySegment prefix, Arena arena) {
        return withUncompressedSize(prefix, arena, size -> size + 1);
    }

    /** The dictionary page at the start of {@code prefix}, its header declaring the size given by {@code resize}. */
    private static MemorySegment withUncompressedSize(MemorySegment prefix, Arena arena, IntUnaryOperator resize) {
        return withHeader(
                prefix,
                arena,
                header -> new PageHeader(
                        header.type(),
                        resize.applyAsInt(header.uncompressedPageSize()),
                        header.compressedPageSize(),
                        header.crc(),
                        header.dataPageHeader(),
                        header.indexPageHeader(),
                        header.dictionaryPageHeader(),
                        header.dataPageHeaderV2()));
    }

    private static MemorySegment withNegativeValueCount(MemorySegment prefix, Arena arena) {
        return withHeader(prefix, arena, PageNarrowedPlanTest::negativeValueCount);
    }

    private static PageHeader negativeValueCount(PageHeader header) {
        DictionaryPageHeader counted = header.dictionaryPageHeader().orElseThrow();
        DictionaryPageHeader negative = new DictionaryPageHeader(-1, counted.encoding(), counted.isSorted());
        return new PageHeader(
                header.type(),
                header.uncompressedPageSize(),
                header.compressedPageSize(),
                header.crc(),
                header.dataPageHeader(),
                header.indexPageHeader(),
                Optional.of(negative),
                header.dataPageHeaderV2());
    }

    /** The page at the head of {@code prefix}, its header rewritten by {@code rewrite}. */
    private static MemorySegment withHeader(MemorySegment prefix, Arena arena, UnaryOperator<PageHeader> rewrite) {
        MemorySegmentInputStream stream = MemorySegmentInputStream.pageHeaderAt(prefix, 0L, prefix.byteSize());
        PageHeader header = stream.readPageHeader();
        ByteArrayOutputStream page = new ByteArrayOutputStream();
        ParquetFormat.writePageHeader(page, rewrite.apply(header));
        MemorySegment payload = prefix.asSlice(stream.position(), header.compressedPageSize());
        page.writeBytes(payload.toArray(ValueLayout.JAVA_BYTE));
        byte[] bytes = page.toByteArray();
        MemorySegment lying = arena.allocate(bytes.length);
        MemorySegment.copy(MemorySegment.ofArray(bytes), 0, lying, 0, bytes.length);
        return lying.asReadOnly();
    }

    private static ColumnChunk withDataPageOffset(ColumnChunk chunk, ColumnMetaData meta, long dataPageOffset) {
        ColumnMetaData moved = new ColumnMetaData(
                meta.type(),
                meta.encodings(),
                meta.pathInSchema(),
                meta.codec(),
                meta.numValues(),
                meta.totalUncompressedSize(),
                meta.totalCompressedSize(),
                meta.keyValueMetadata(),
                dataPageOffset,
                meta.indexPageOffset(),
                OptionalLong.empty(),
                meta.statistics(),
                meta.encodingStats(),
                meta.bloomFilterOffset(),
                meta.bloomFilterLength(),
                meta.sizeStatistics(),
                meta.geospatialStatistics());
        return new ColumnChunk(
                chunk.filePath(),
                chunk.fileOffset(),
                Optional.of(moved),
                chunk.offsetIndexOffset(),
                chunk.offsetIndexLength(),
                chunk.columnIndexOffset(),
                chunk.columnIndexLength(),
                chunk.cryptoMetadata(),
                chunk.encryptedColumnMetadata());
    }

    private static RowRanges firstAndLastRows() {
        return new RowRanges(List.of(new Range(0, 9), new Range(ROW_COUNT - 10, ROW_COUNT - 1)));
    }

    /** The rows of {@code pages}, given in ascending order. */
    private static RowRanges rowsOfPages(int... pages) {
        List<Range> rows = new ArrayList<>(pages.length);
        for (int page : pages) {
            long firstRow = (long) page * PAGE_VALUE_LIMIT;
            rows.add(new Range(firstRow, firstRow + PAGE_VALUE_LIMIT - 1));
        }
        return new RowRanges(rows);
    }

    /** Encoding statistics counting one dictionary page and data pages of two encodings. */
    private static List<EncodingStats> statsWith(int dictionaryEncodedPages, int plainPages) {
        return List.of(
                new EncodingStats(PageType.DICTIONARY_PAGE, Encoding.PLAIN, 1),
                new EncodingStats(PageType.DATA_PAGE, Encoding.RLE_DICTIONARY, dictionaryEncodedPages),
                new EncodingStats(PageType.DATA_PAGE, Encoding.PLAIN, plainPages));
    }

    private static IndexSectionLoader indexLoader(ByteRangeSource source) {
        return new IndexSectionLoader() {
            @Override
            public OffsetIndex readOffsetIndex(long offset, int length) {
                return ParquetFormat.readOffsetIndex(source, offset, length);
            }

            @Override
            public ColumnIndex readColumnIndex(long offset, int length) {
                return ParquetFormat.readColumnIndex(source, offset, length);
            }

            @Override
            public SplitBlockBloomFilter readBloom(long offset, int length) {
                throw new UnsupportedOperationException("bloom filters are not used in this test");
            }
        };
    }

    // -------------------------------------------------------------------------
    // File writing
    // -------------------------------------------------------------------------

    /**
     * Writes one row group of {@value #ROW_COUNT} rows over two long columns, {@value #PAGE_VALUE_LIMIT} rows per page.
     * Column {@code a} counts up and is pinned to {@code PLAIN}; column {@code b} cycles over four values and is pinned
     * to dictionary encoding, which gives it a dictionary page ahead of its first data page.
     */
    private static Path writeTwentyPagesPerColumn() throws IOException {
        Path target = tempDir.resolve("page-narrowed-plan.parquet");
        WriteOptions options = WriteOptions.builder()
                .tempDir(tempDir)
                .pageValueLimit(PAGE_VALUE_LIMIT)
                .defaultCompression(Compression.uncompressed())
                .rowGroupSize(RowGroupSize.rows(ROW_COUNT))
                .encodingPolicy(A.dot(), EncodingPolicy.FORCE_PLAIN)
                .encodingPolicy(B.dot(), EncodingPolicy.AUTO)
                .build();
        List<Map<ColumnPath, Object>> rows = new ArrayList<>(ROW_COUNT);
        for (int i = 0; i < ROW_COUNT; i++) {
            Map<ColumnPath, Object> row = new HashMap<>();
            row.put(A, Long.valueOf(i));
            row.put(B, Long.valueOf(i % 4));
            rows.add(row);
        }
        try (ParquetFileWriter writer = ParquetFileWriter.create(Files.newOutputStream(target), SCHEMA, options)) {
            writer.writeBatch(WriteFixtures.batch(SCHEMA, rows));
        }
        return target;
    }

    private static ParquetSchema twoLongColumnsSchema() {
        List<SchemaNode> leaves = List.of(requiredLong(A.name()), requiredLong(B.name()));
        SchemaNode.Group root = new SchemaNode.Group("schema", Repetition.REQUIRED, leaves, Optional.empty(), -1);
        return new ParquetSchema(root);
    }

    private static SchemaNode.Primitive requiredLong(String name) {
        return new SchemaNode.Primitive(
                name, Repetition.REQUIRED, PrimitiveKind.INT64, OptionalInt.empty(), Optional.empty(), -1);
    }
}
