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
package io.tileverse.parquetry.data;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import io.tileverse.parquetry.columnar.ParquetRecordBatch;
import io.tileverse.parquetry.internal.read.RowGroupSurvivor;

/** Bounded ordered fan-out of independent row-group pipelines. */
final class OrderedRowGroupBatches implements AutoCloseable {

    private sealed interface Item {
        record Batch(ParquetRecordBatch value) implements Item {}

        record Failure(Throwable value) implements Item {}

        record End() implements Item {}
    }

    private final List<RowGroupSurvivor> groups;
    private final Function<RowGroupSurvivor, Stream<ParquetRecordBatch>> pipeline;
    private final int width;
    private final ExecutorService executor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("parquetry-row-group-stage-", 0).factory());
    private final List<ArrayBlockingQueue<Item>> queues;
    private final List<Future<?>> futures = new ArrayList<>();
    private int submitted;
    private volatile boolean closed;

    private OrderedRowGroupBatches(
            List<RowGroupSurvivor> groups, Function<RowGroupSurvivor, Stream<ParquetRecordBatch>> pipeline, int width) {
        this.groups = List.copyOf(groups);
        this.pipeline = pipeline;
        this.width = Math.max(1, width);
        this.queues = groups.stream().map(_ -> new ArrayBlockingQueue<Item>(1)).toList();
        submitThrough(Math.min(groups.size(), this.width));
    }

    static Stream<ParquetRecordBatch> stream(
            List<RowGroupSurvivor> groups, Function<RowGroupSurvivor, Stream<ParquetRecordBatch>> pipeline, int width) {
        OrderedRowGroupBatches ordered = new OrderedRowGroupBatches(groups, pipeline, width);
        Spliterator<ParquetRecordBatch> spliterator =
                new Spliterators.AbstractSpliterator<>(Long.MAX_VALUE, Spliterator.ORDERED | Spliterator.NONNULL) {
                    int group;

                    @Override
                    public boolean tryAdvance(Consumer<? super ParquetRecordBatch> action) {
                        while (group < groups.size()) {
                            Item item = ordered.take(group);
                            switch (item) {
                                case Item.Batch(ParquetRecordBatch batch) -> {
                                    action.accept(batch);
                                    return true;
                                }
                                case Item.End _ -> {
                                    group++;
                                    ordered.submitThrough(Math.min(groups.size(), group + ordered.width));
                                }
                                case Item.Failure(Throwable failure) -> throw propagate(failure);
                            }
                        }
                        return false;
                    }
                };
        return StreamSupport.stream(spliterator, false).onClose(ordered::close);
    }

    private synchronized void submitThrough(int exclusive) {
        while (!closed && submitted < exclusive) {
            int index = submitted++;
            futures.add(executor.submit(() -> run(index)));
        }
    }

    private void run(int index) {
        ArrayBlockingQueue<Item> queue = queues.get(index);
        try (Stream<ParquetRecordBatch> batches = pipeline.apply(groups.get(index))) {
            Iterator<ParquetRecordBatch> iterator = batches.iterator();
            while (iterator.hasNext()) {
                ParquetRecordBatch batch = iterator.next();
                try {
                    queue.put(new Item.Batch(batch));
                } catch (InterruptedException e) {
                    batch.close();
                    throw e;
                }
            }
            queue.put(new Item.End());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable failure) {
            offerFailure(queue, failure);
        }
    }

    private Item take(int index) {
        try {
            return queues.get(index).take();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while awaiting row-group output", e);
        }
    }

    private static void offerFailure(ArrayBlockingQueue<Item> queue, Throwable failure) {
        try {
            queue.put(new Item.Failure(failure));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure.addSuppressed(e);
        }
    }

    private static RuntimeException propagate(Throwable failure) {
        return failure instanceof RuntimeException runtime ? runtime : new IllegalStateException(failure);
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        futures.forEach(future -> future.cancel(true));
        executor.shutdownNow();
        for (ArrayBlockingQueue<Item> queue : queues) {
            Item item;
            while ((item = queue.poll()) != null) {
                if (item instanceof Item.Batch(ParquetRecordBatch batch)) batch.close();
            }
        }
    }
}
