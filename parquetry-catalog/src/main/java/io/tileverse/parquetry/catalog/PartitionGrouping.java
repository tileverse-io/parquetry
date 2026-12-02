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
package io.tileverse.parquetry.catalog;

import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.SequencedMap;

import io.tileverse.parquetry.dataset.HivePartitionResolver;
import io.tileverse.parquetry.io.FileEntry;

/**
 * Groups the files of one listing by their Hive partition segments and names each group. A partition segment is a
 * {@code key=value} directory segment, as decided by {@link HivePartitionResolver#isPartitionSegment}. The directories
 * of a file are given by {@link HivePartitionResolver#directorySegments(URI, String)}: the segments of the listing root
 * path, followed by the directory segments of its relative path. A {@code key=value} folder above the root counts as a
 * partition. The file name is never a partition segment. The names follow the rule of the GeoTools community GeoParquet
 * store.
 *
 * <p>A name uses the folder names as written in the listing, not URL-decoded: the folder {@code name=a%20b} gives
 * {@code name_a_20b}. The URI escaping of the root is not part of a name: the root {@code file:///d/my%20data/} has the
 * folder {@code my data}, which gives {@code my_data}.
 */
final class PartitionGrouping {

    private static final String PARQUET_SUFFIX = ".parquet";

    private PartitionGrouping() {}

    /** A named group of files, in listing order. */
    record Group(String name, List<FileEntry> files) {
        Group {
            files = List.copyOf(files);
        }
    }

    /**
     * Groups {@code files} by their first {@code depth} partition segments, or by all of them when {@code depth} is
     * empty. A file without partition segments forms its own group. With a depth of zero, the partitioned files group
     * by their base path: the segments before the first partition segment. Groups keep the order of their first file.
     *
     * @throws IllegalArgumentException when {@code depth} is negative
     * @throws IllegalStateException when two groups derive the same name
     */
    static List<Group> group(URI root, List<FileEntry> files, OptionalInt depth) {
        requireNonNegative(depth);
        SequencedMap<GroupKey, List<FileEntry>> byKey = filesByKey(root, files, depth);
        return namedGroups(root, byKey);
    }

    /**
     * The NCName form of {@code raw}, as built by the community store for a layer name. Characters outside
     * {@code [a-zA-Z0-9_.-]} become {@code _}, runs of {@code _} and {@code -} collapse into one {@code _}, and a name
     * that starts with neither a letter nor {@code _} gets a leading {@code _}. One trailing {@code _} is dropped from
     * a longer name. For example, {@code key=} gives {@code key}. A blank input gives {@code _}.
     */
    static String toNCName(String raw) {
        if (raw == null || raw.isBlank()) {
            return "_";
        }
        String allowed = raw.trim().replaceAll("[^a-zA-Z0-9_.-]", "_");
        String name = allowed.replaceAll("[_-]+", "_");
        if (name.equals("_")) {
            return "_";
        }
        if (!startsWithLetterOrUnderscore(name)) {
            name = "_" + name;
        }
        if (name.length() > 1 && name.endsWith("_")) {
            name = name.substring(0, name.length() - 1);
        }
        return name;
    }

    /**
     * Rejects a negative {@code depth}.
     *
     * @throws IllegalArgumentException when {@code depth} is negative
     */
    static void requireNonNegative(OptionalInt depth) {
        if (depth.isPresent() && depth.getAsInt() < 0) {
            throw new IllegalArgumentException("partition depth is negative: " + depth.getAsInt());
        }
    }

    private static SequencedMap<GroupKey, List<FileEntry>> filesByKey(
            URI root, List<FileEntry> files, OptionalInt depth) {
        SequencedMap<GroupKey, List<FileEntry>> byKey = new LinkedHashMap<>();
        for (FileEntry file : files) {
            GroupKey key = keyOf(root, file, depth);
            byKey.computeIfAbsent(key, k -> new ArrayList<>()).add(file);
        }
        return byKey;
    }

    private static List<Group> namedGroups(URI root, SequencedMap<GroupKey, List<FileEntry>> byKey) {
        SequencedMap<String, Group> byName = new LinkedHashMap<>();
        for (Map.Entry<GroupKey, List<FileEntry>> entry : byKey.entrySet()) {
            Group group = new Group(nameOf(entry.getKey(), root), entry.getValue());
            Group colliding = byName.putIfAbsent(group.name(), group);
            if (colliding != null) {
                throw sameName(colliding, group);
            }
        }
        return List.copyOf(byName.values());
    }

    private static GroupKey keyOf(URI root, FileEntry file, OptionalInt depth) {
        List<String> path = HivePartitionResolver.directorySegments(root, file.relativePath());
        int firstPartition = indexOfFirstPartition(path);
        if (firstPartition < 0) {
            return new SingleFile(file.relativePath());
        }
        List<String> base = path.subList(0, firstPartition);
        List<String> retained = retained(partitions(path), depth);
        if (retained.isEmpty()) {
            return new BaseFolder(base);
        }
        return new Partition(base, retained);
    }

    private static int indexOfFirstPartition(List<String> path) {
        for (int i = 0; i < path.size(); i++) {
            if (HivePartitionResolver.isPartitionSegment(path.get(i))) {
                return i;
            }
        }
        return -1;
    }

    private static List<String> partitions(List<String> path) {
        return path.stream().filter(HivePartitionResolver::isPartitionSegment).toList();
    }

    private static List<String> retained(List<String> partitions, OptionalInt depth) {
        if (depth.isEmpty()) {
            return partitions;
        }
        int levels = Math.min(depth.getAsInt(), partitions.size());
        return partitions.subList(0, levels);
    }

    private static String nameOf(GroupKey key, URI root) {
        return switch (key) {
            case SingleFile(String relativePath) -> toNCName(fileNameWithoutSuffix(relativePath));
            case Partition(List<String> _, List<String> retained) -> toNCName(String.join("/", retained));
            case BaseFolder(List<String> base) -> toNCName(folderName(base, root));
        };
    }

    private static IllegalStateException sameName(Group first, Group second) {
        String firstFile = first.files().getFirst().relativePath();
        String secondFile = second.files().getFirst().relativePath();
        return new IllegalStateException("files '" + firstFile + "' and '" + secondFile
                + "' both derive the dataset name '" + first.name() + "'");
    }

    private static String fileNameWithoutSuffix(String relativePath) {
        String fileName = relativePath.substring(relativePath.lastIndexOf('/') + 1);
        if (fileName.endsWith(PARQUET_SUFFIX)) {
            return fileName.substring(0, fileName.length() - PARQUET_SUFFIX.length());
        }
        return fileName;
    }

    // The bucket of an object store URI is its authority, not a path segment.
    private static String folderName(List<String> base, URI root) {
        if (!base.isEmpty()) {
            return base.getLast();
        }
        String authority = root.getAuthority();
        return authority == null ? "" : authority;
    }

    private static boolean startsWithLetterOrUnderscore(String name) {
        char first = name.charAt(0);
        return Character.isLetter(first) || first == '_';
    }

    /** The identity of a group. The three kinds never compare equal to each other. */
    private sealed interface GroupKey {}

    /** A file without partition segments, identified by its relative path. */
    private record SingleFile(String relativePath) implements GroupKey {}

    /** Files sharing a base path and the retained partition segments. */
    private record Partition(List<String> base, List<String> retained) implements GroupKey {
        Partition {
            base = List.copyOf(base);
            retained = List.copyOf(retained);
        }
    }

    /** Partitioned files sharing a base path, when no partition segment is retained. */
    private record BaseFolder(List<String> base) implements GroupKey {
        BaseFolder {
            base = List.copyOf(base);
        }
    }
}
