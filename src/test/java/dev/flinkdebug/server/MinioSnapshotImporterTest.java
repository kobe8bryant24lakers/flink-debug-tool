package dev.flinkdebug.server;

import dev.flinkdebug.core.SnapshotSession;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.runtime.checkpoint.CheckpointProperties;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.IncrementalKeyedStateHandle;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.runtime.state.filesystem.RelativeFileStateHandle;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class MinioSnapshotImporterTest {
    @TempDir Path directory;

    @Test void downloadsSharedOutsideCheckpointAndDeduplicatesReferences() throws Exception {
        var source = source("s3://fixture-bucket/job/shared/状态 %25.sst");
        var opened = new ArrayList<String>();
        var progress = new ArrayList<SnapshotImporter.ImportProgress>();
        try (SnapshotSession session = new MinioSnapshotImporter().download("fixture-bucket",
                "job/chk-42/_metadata", null, directory, List.of(), progress::add, wrap(source, opened))) {
            assertEquals(42, session.report().checkpointId());
            assertTrue(session.report().files().stream().allMatch(file ->
                    List.of("PRESENT", "EMBEDDED").contains(file.availability())));
            assertArrayEquals(new byte[]{1, 2, 3}, Files.readAllBytes(
                    directory.resolve("objects/job/shared/状态 %25.sst")));
            assertEquals(List.of("job/chk-42/_metadata", "job/shared/状态 %25.sst"), opened);
            assertEquals("READY", progress.get(progress.size() - 1).phase());
        }
    }

    @Test void refusesLocalServerFilesAndOtherBuckets() throws Exception {
        Path local = directory.resolve("private-file");
        Files.write(local, new byte[]{1, 2, 3});
        for (String path : List.of(local.toUri().toString(), "s3://other-bucket/private.sst")) {
            var source = source(path);
            var opened = new ArrayList<String>();
            assertThrows(MinioSnapshotImporter.ImportFailure.class, () ->
                    new MinioSnapshotImporter().download("fixture-bucket", "job/chk-42/_metadata", null,
                            directory.resolve(UUID.randomUUID().toString()), List.of(), p -> {}, wrap(source, opened)));
            assertEquals(List.of("job/chk-42/_metadata"), opened);
        }
    }

    @Test void explicitlyRelocatesOriginalSnapshotFolder() throws Exception {
        var source = source("file:/old/savepoint/state.sst");
        source.put("job/chk-42/state.sst", new byte[]{1, 2, 3});
        try (var session = new MinioSnapshotImporter().download("fixture-bucket", "job/chk-42/_metadata",
                "file:/old/savepoint", directory, List.of(), p -> {}, wrap(source, new ArrayList<>()))) {
            assertTrue(session.report().files().stream().allMatch(f ->
                    List.of("PRESENT", "EMBEDDED").contains(f.availability())));
        }
    }

    @Test void enforcesDownloadByteAndUniqueFileLimits() throws Exception {
        var source = source("s3://fixture-bucket/job/shared/state.sst");
        long metadataBytes = source.get("job/chk-42/_metadata").length;
        assertThrows(MinioSnapshotImporter.ImportFailure.class, () ->
                new MinioSnapshotImporter(metadataBytes + 2, 5000).download("fixture-bucket",
                        "job/chk-42/_metadata", null, directory.resolve("bytes"), List.of(), p -> {}, wrap(source, new ArrayList<>())));
        assertThrows(MinioSnapshotImporter.ImportFailure.class, () ->
                new MinioSnapshotImporter(1024 * 1024, 1).download("fixture-bucket",
                        "job/chk-42/_metadata", null, directory.resolve("files"), List.of(), p -> {}, wrap(source, new ArrayList<>())));
    }

    @Test void rejectsTruncatedDownloadAndRemovesPartialFile() {
        var source = new MinioSnapshotImporter.ObjectSource() {
            public long size(String key) { return 10; }
            public InputStream open(String key) { return new ByteArrayInputStream(new byte[]{1}); }
        };
        assertThrows(MinioSnapshotImporter.ImportFailure.class, () -> new MinioSnapshotImporter().download(
                "fixture-bucket", "job/_metadata", null, directory, List.of(), p -> {}, source));
        assertFalse(Files.exists(directory.resolve("objects/job/_metadata")));
    }

    @Test void rejectsSymlinkAndHonorsCancellation() throws Exception {
        Path outside = directory.resolve("outside");
        Path work = directory.resolve("work");
        Files.createDirectories(outside);
        Files.createDirectories(work.resolve("objects"));
        try {
            Files.createSymbolicLink(work.resolve("objects/job"), outside);
            assertThrows(MinioSnapshotImporter.ImportFailure.class, () -> new MinioSnapshotImporter().download(
                    "fixture-bucket", "job/_metadata", null, work, List.of(), p -> {}, wrap(Map.of(), new ArrayList<>())));
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException unsupported) {
            // Windows CI may not grant symlink creation. Cancellation is still checked on every OS.
        }
        Thread.currentThread().interrupt();
        try {
            assertThrows(InterruptedException.class, () -> new MinioSnapshotImporter().download(
                    "fixture-bucket", "_metadata", null, directory.resolve("cancelled"), List.of(), p -> {}, wrap(Map.of(), new ArrayList<>())));
        } finally { Thread.interrupted(); }
    }

    @Test void validatesEndpointAndKeysWithoutLeakingSuppliedCredentials() {
        for (String input : List.of("ftp://host", "https://secret:password@host", "https://host/path", "https://host?secret=password")) {
            var error = assertThrows(IllegalArgumentException.class, () -> MinioSnapshotImporter.endpoint(input));
            assertFalse(error.getMessage().contains("password"));
        }
        for (String key : List.of("../_metadata", "a/../b", "a/./b", "a//b", "a\\b", "/a", "a\u0000b")) {
            assertThrows(IllegalArgumentException.class, () -> MinioSnapshotImporter.safeKey(key));
        }
        assertEquals("job/with space/_metadata", MinioSnapshotImporter.metadataKey("s3://fixture-bucket/job/with%20space/", "fixture-bucket"));
        assertEquals("_metadata", MinioSnapshotImporter.metadataKey("_metadata", "fixture-bucket"));
        assertThrows(IllegalArgumentException.class, () -> MinioSnapshotImporter.metadataKey("s3://other/job", "fixture-bucket"));
    }

    @Test void relativeFileHandlesResolveBelowTheRemoteMetadataDirectory() throws Exception {
        var handle = new RelativeFileStateHandle(new org.apache.flink.core.fs.Path("file:/old/runtime/state.sst"), "state.sst", 3);
        var source = source(handle);
        source.put("job/chk-42/state.sst", new byte[]{1, 2, 3});
        var opened = new ArrayList<String>();
        try (var session = new MinioSnapshotImporter().download("fixture-bucket", "job/chk-42/_metadata", null,
                directory, List.of(), p -> {}, wrap(source, opened))) {
            assertTrue(session.report().files().stream().allMatch(file -> List.of("PRESENT", "EMBEDDED").contains(file.availability())));
            assertEquals(List.of("job/chk-42/_metadata", "job/chk-42/state.sst"), opened);
        }
    }

    @Test void refusesToOverwriteAnExistingObjectWithoutDeletingItsContents() throws Exception {
        Path existing = directory.resolve("objects/job/chk-42/_metadata");
        Files.createDirectories(existing.getParent());
        Files.writeString(existing, "preserve this existing file");
        var source = source("s3://fixture-bucket/job/shared/state.sst");
        assertThrows(java.nio.file.FileAlreadyExistsException.class, () -> new MinioSnapshotImporter().download(
                "fixture-bucket", "job/chk-42/_metadata", null, directory, List.of(), p -> {}, wrap(source, new ArrayList<>())));
        assertEquals("preserve this existing file", Files.readString(existing));
    }

    @Test void progressCancellationStopsBeforeDownloadingTheNextObjectAndClosesReadySnapshots() throws Exception {
        var source = source("s3://fixture-bucket/job/shared/state.sst");
        var opened = new ArrayList<String>();
        assertThrows(CancellationException.class, () -> new MinioSnapshotImporter().download("fixture-bucket", "job/chk-42/_metadata", null,
                directory.resolve("cancel-progress"), List.of(), update -> {
                    if (update.phase().equals("DOWNLOADING")) throw new CancellationException();
                }, wrap(source, opened)));
        assertEquals(List.of("job/chk-42/_metadata"), opened);
        assertThrows(CancellationException.class, () -> new MinioSnapshotImporter().download("fixture-bucket", "job/chk-42/_metadata", null,
                directory.resolve("cancel-ready"), List.of(), update -> {
                    if (update.phase().equals("READY")) throw new CancellationException();
                }, wrap(source, new ArrayList<>())));
    }

    @Test void aLargeObjectCanBeCancelledMidDownloadAndItsPartialFileIsRemoved() throws Exception {
        byte[] object = new byte[10 * 1024 * 1024];
        var source = new MinioSnapshotImporter.ObjectSource() {
            public long size(String key) { return object.length; }
            public InputStream open(String key) { return new ByteArrayInputStream(object); }
        };
        List<SnapshotImporter.ImportProgress> observed = new ArrayList<>();
        assertThrows(CancellationException.class, () -> new MinioSnapshotImporter().download("fixture-bucket", "job/_metadata", null,
                directory, List.of(), update -> {
                    observed.add(update);
                    if (update.bytes() >= 8L * 1024 * 1024) throw new CancellationException();
                }, source));
        assertEquals(8L * 1024 * 1024, observed.get(0).bytes());
        assertEquals(0, observed.get(0).files());
        assertFalse(Files.exists(directory.resolve("objects/job/_metadata")));
    }

    @Test void theActualMinioSdkDownloadsReferencedObjectsAndSanitizesSignedErrorResponses() throws Exception {
        var objects = source("s3://fixture-bucket/job/shared/状态 %25.sst");
        var requests = new CopyOnWriteArrayList<String>();
        HttpServer s3 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        s3.createContext("/", exchange -> {
            try (exchange) {
                String key = exchange.getRequestURI().getPath().replaceFirst("^/fixture-bucket/", "");
                requests.add(exchange.getRequestMethod() + " " + key);
                if (key.equals("denied/_metadata")) {
                    byte[] error = ("<Error><Code>AccessDenied</Code><Message>never-echo-sdk-secret</Message>"
                            + "<AWSAccessKeyId>synthetic-access-key</AWSAccessKeyId><RequestId>test</RequestId></Error>")
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(403, "HEAD".equals(exchange.getRequestMethod()) ? -1 : error.length);
                    if (!"HEAD".equals(exchange.getRequestMethod())) exchange.getResponseBody().write(error);
                    return;
                }
                byte[] object = objects.get(key);
                if (object == null) { exchange.sendResponseHeaders(404, -1); return; }
                exchange.getResponseHeaders().set("Content-Length", Integer.toString(object.length));
                exchange.getResponseHeaders().set("Last-Modified", "Sun, 29 Nov 2026 00:00:00 GMT");
                exchange.getResponseHeaders().set("ETag", "\"synthetic-etag\"");
                exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
                exchange.sendResponseHeaders(200, "HEAD".equals(exchange.getRequestMethod()) ? -1 : object.length);
                if (!"HEAD".equals(exchange.getRequestMethod())) exchange.getResponseBody().write(object);
            }
        });
        s3.start();
        try {
            String endpoint = "http://127.0.0.1:" + s3.getAddress().getPort();
            var request = new SnapshotImporter.ImportRequest(endpoint, "synthetic-access-key", "never-echo-sdk-secret",
                    "us-east-1", "fixture-bucket", "job/chk-42/_metadata", true);
            try (var session = new MinioSnapshotImporter().importSnapshot(request, directory.resolve("download"), List.of(), p -> {})) {
                assertEquals(42, session.report().checkpointId());
                assertEquals(2, requests.stream().filter(line -> line.startsWith("GET ")).count());
                assertTrue(requests.contains("GET job/shared/状态 %25.sst"));
                assertFalse(requests.stream().anyMatch(line -> line.contains("list-type")));
            }
            var bad = new SnapshotImporter.ImportRequest(endpoint, "synthetic-access-key", "never-echo-sdk-secret",
                    "us-east-1", "fixture-bucket", "denied/_metadata", true);
            var failure = assertThrows(MinioSnapshotImporter.ImportFailure.class, () -> new MinioSnapshotImporter()
                    .importSnapshot(bad, directory.resolve("denied"), List.of(), p -> {}));
            assertFalse(failure.toString().contains("never-echo-sdk-secret"));
            assertFalse(failure.toString().contains("synthetic-access-key"));
            assertNull(failure.getCause(), "SDK causes can contain signed credential-bearing requests");
        } finally { s3.stop(0); }
    }

    private static MinioSnapshotImporter.ObjectSource wrap(Map<String, byte[]> objects, List<String> opened) {
        return new MinioSnapshotImporter.ObjectSource() {
            public long size(String key) { return objects.get(key).length; }
            public InputStream open(String key) {
                opened.add(key);
                return new ByteArrayInputStream(objects.get(key));
            }
        };
    }

    private static Map<String, byte[]> source(String stateUri) throws Exception {
        return source(new FileStateHandle(new org.apache.flink.core.fs.Path(stateUri), 3));
    }

    private static Map<String, byte[]> source(FileStateHandle handle) throws Exception {
        var state = new IncrementalRemoteKeyedStateHandle(UUID.randomUUID(), new KeyGroupRange(0, 127), 42,
                List.of(IncrementalKeyedStateHandle.HandleAndLocalPath.of(handle, "state.sst"),
                        IncrementalKeyedStateHandle.HandleAndLocalPath.of(handle, "duplicate.sst")),
                List.of(), new ByteStreamStateHandle("meta", new byte[]{9}));
        var operator = new OperatorState(new OperatorID(1, 2), 1, 128);
        operator.putState(0, OperatorSubtaskState.builder().setManagedKeyedState(state).build());
        var metadata = new CheckpointMetadata(42, List.of(operator), List.of(), CheckpointProperties.forCheckpoint(
                org.apache.flink.runtime.checkpoint.CheckpointRetentionPolicy.NEVER_RETAIN_AFTER_TERMINATION));
        var output = new ByteArrayOutputStream();
        try (var stream = new DataOutputStream(output)) { Checkpoints.storeCheckpointMetadata(metadata, stream); }
        var source = new HashMap<String, byte[]>();
        source.put("job/chk-42/_metadata", output.toByteArray());
        source.put("job/shared/state.sst", new byte[]{1, 2, 3});
        source.put("job/shared/状态 %25.sst", new byte[]{1, 2, 3});
        return source;
    }
}
