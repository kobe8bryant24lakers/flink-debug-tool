package dev.flinkdebug.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.flinkdebug.core.SnapshotInspector;
import dev.flinkdebug.core.SnapshotSession;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.KeyGroupRangeOffsets;
import org.apache.flink.runtime.state.KeyGroupsSavepointStateHandle;
import org.apache.flink.runtime.state.KeyedBackendSerializationProxy;
import org.apache.flink.runtime.state.SerializedCompositeKeyBuilder;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.ServerSocket;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.apache.flink.runtime.state.FullSnapshotUtil.END_OF_KEY_GROUP_MARK;
import static org.apache.flink.runtime.state.FullSnapshotUtil.setMetaDataFollowsFlagInKey;
import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot.CommonOptionsKeys.KEYED_STATE_TYPE;
import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot.CommonSerializerKeys.NAMESPACE_SERIALIZER;
import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot.CommonSerializerKeys.VALUE_SERIALIZER;
import static org.junit.jupiter.api.Assertions.*;

class BrowserServerTest {
    @TempDir Path temporary;
    private static final String TOKEN = "synthetic-test-token-0123456789";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final OperatorID OPERATOR = new OperatorID(41, 42);
    private static final String IMPORT = "{\"endpoint\":\"http://minio.invalid:9000\",\"accessKey\":\"synthetic-access\",\"secretKey\":\"never-echo-this-secret\",\"region\":\"us-east-1\",\"bucket\":\"test\",\"metadataKey\":\"snapshot/_metadata\"}";
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    @Test void timerAndTtlSentinelsReachBrowserAsExactDecimalStrings() throws Exception {
        var entry = new dev.flinkdebug.core.PreviewReport.StateEntry("timer", 0, "key", "GlobalWindow",
                null, "", "", "DECODED: TIMER", null, Long.MIN_VALUE, Long.MAX_VALUE, "event-time");
        JsonNode json = JSON.readTree(BrowserServer.jsonMapper().writeValueAsBytes(entry));
        assertTrue(json.get("timerTimestamp").isTextual());
        assertEquals("9223372036854775807", json.get("timerTimestamp").asText());
        assertEquals("-9223372036854775808", json.get("ttlTimestamp").asText());
        assertTrue(json.get("keyGroup").isInt());
    }

    @Test void enforcesBearerOriginMethodJsonAndSessionCapacity() throws Exception {
        try (BrowserServer server = server((request, workspace, jars, progress) -> fixture(workspace))) {
            assertEquals(200, send(server, "GET", "/api/health", null, null, null).statusCode());
            assertEquals(401, send(server, "POST", "/api/sessions", null, null, null).statusCode());
            assertEquals(401, send(server, "POST", "/api/sessions", "wrong-token", null, null).statusCode());
            assertEquals(403, send(server, "POST", "/api/sessions", TOKEN, null, "https://attacker.invalid").statusCode());
            HttpResponse<String> created = send(server, "POST", "/api/sessions", TOKEN, null, "http://127.0.0.1:" + server.port());
            assertEquals(201, created.statusCode());
            String id = json(created).get("id").asText();
            assertEquals("CREATED", json(created).get("status").asText());
            assertEquals(405, send(server, "PUT", "/api/sessions/" + id, TOKEN, null, null).statusCode());
            assertEquals(400, send(server, "POST", "/api/sessions/" + id + "/import", TOKEN, "{", null).statusCode());
            for (int attempt = 0; attempt < 8; attempt++) {
                HttpResponse<String> oversized = send(server, "POST", "/api/sessions/" + id + "/import", TOKEN, " ".repeat(65 * 1024), null);
                assertEquals(413, oversized.statusCode());
                assertEquals("close", oversized.headers().firstValue("Connection").orElseThrow());
                assertEquals(200, send(server, "GET", "/api/health", null, null, null).statusCode());
            }
            for (int i = 1; i < 4; i++) assertEquals(201, send(server, "POST", "/api/sessions", TOKEN, null, null).statusCode());
            assertEquals(429, send(server, "POST", "/api/sessions", TOKEN, null, null).statusCode());
            assertTrue(created.headers().firstValue("Content-Security-Policy").orElseThrow().contains("frame-ancestors 'none'"));
            assertTrue(created.headers().firstValue("Access-Control-Allow-Origin").isEmpty());
        }
        assertEquals(0, children(temporary));
    }

    @Test void uploadsValidatedJarsWithoutOverwritingThenImportsAndPagesRealFlinkState() throws Exception {
        AtomicBoolean loadedJar = new AtomicBoolean();
        try (BrowserServer server = server((request, workspace, jars, progress) -> {
            assertEquals("never-echo-this-secret", request.secretKey());
            assertEquals(1, jars.size());
            assertTrue(Files.isRegularFile(jars.get(0)), "A rejected duplicate upload must preserve the first JAR");
            loadedJar.set(true);
            progress.accept(new SnapshotImporter.ImportProgress("DOWNLOADING", 1, 100, "secret never-echo-this-secret"));
            return fixture(workspace);
        })) {
            String id = create(server);
            byte[] jar = jar();
            String filename = java.net.URLEncoder.encode("业务 job.JAR", StandardCharsets.UTF_8);
            assertEquals(201, upload(server, id, filename, jar).statusCode());
            assertEquals(409, upload(server, id, filename, jar).statusCode());
            assertEquals(400, upload(server, id, "..%2Fescape.jar", jar).statusCode());
            assertEquals(400, upload(server, id, "bad.jar", new byte[]{1, 2, 3}).statusCode());
            assertEquals(202, send(server, "POST", "/api/sessions/" + id + "/import", TOKEN, IMPORT, null).statusCode());
            JsonNode ready = awaitStatus(server, id, "READY");
            assertTrue(loadedJar.get());
            assertEquals(7, ready.path("report").path("checkpointId").asInt());
            assertEquals(1, ready.path("report").path("operators").size());
            assertFalse(ready.toString().contains("never-echo-this-secret"));
            assertEquals(409, upload(server, id, "late.jar", jar).statusCode());
            assertEquals(400, send(server, "POST", "/api/sessions/" + id + "/preview", TOKEN,
                    "{\"operatorId\":\"" + OPERATOR.toHexString() + "\",\"timerFrom\":1.5}", null).statusCode());
            assertEquals(400, send(server, "POST", "/api/sessions/" + id + "/preview", TOKEN,
                    "{\"operatorId\":\"" + OPERATOR.toHexString() + "\",\"subtask\":null}", null).statusCode());
            String query = "{\"operatorId\":\"" + OPERATOR.toHexString() + "\",\"subtask\":0,\"limit\":1,\"stateName\":\"messages\",\"valueContains\":\"hello\"}";
            HttpResponse<String> first = send(server, "POST", "/api/sessions/" + id + "/preview", TOKEN, query, null);
            assertEquals(200, first.statusCode(), first.body());
            assertEquals(1, json(first).path("entries").size());
            assertTrue(json(first).path("page").path("hasMore").asBoolean());
            String next = query.substring(0, query.length() - 1) + ",\"offset\":1}";
            HttpResponse<String> last = send(server, "POST", "/api/sessions/" + id + "/preview", TOKEN, next, null);
            assertEquals(200, last.statusCode(), last.body());
            assertEquals(1, json(last).path("entries").size());
            assertFalse(json(last).path("page").path("hasMore").asBoolean());
            assertTrue(json(last).path("page").path("complete").asBoolean());
            assertEquals(204, send(server, "DELETE", "/api/sessions/" + id, TOKEN, null, null).statusCode());
            assertEquals(404, send(server, "GET", "/api/sessions/" + id, TOKEN, null, null).statusCode());
        }
        assertEquals(0, children(temporary));
    }

    @Test void uploadAndImportDiskLimitsLeaveNoPartialUploadAndErrorsNeverEchoCredentials() throws Exception {
        BrowserServer.Config config = new BrowserServer.Config("127.0.0.1", 0, temporary, TOKEN, 4,
                256, 512, Duration.ofMinutes(1), Duration.ofMinutes(1));
        try (BrowserServer server = new BrowserServer(config, (request, workspace, jars, progress) -> {
            throw new IOException("Authorization secretKey=" + request.secretKey());
        })) {
            server.start();
            String id = create(server);
            assertEquals(413, upload(server, id, "too-big.jar", new byte[257]).statusCode());
            assertEquals(202, send(server, "POST", "/api/sessions/" + id + "/import", TOKEN, IMPORT, null).statusCode());
            JsonNode failed = awaitStatus(server, id, "FAILED");
            assertEquals("IMPORT_FAILED", failed.path("error").path("error").asText());
            assertFalse(failed.toString().contains("never-echo-this-secret"));
            assertFalse(failed.toString().contains("secretKey"));
        }
        assertEquals(0, children(temporary));
    }

    @Test void deletingAnImportInterruptsTheWorkerAndDeletesOnlyItsOwnWorkspace() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        AtomicReference<Path> imported = new AtomicReference<>();
        Path protectedDirectory = Files.createDirectory(temporary.resolve("protected"));
        Path protectedFile = Files.writeString(protectedDirectory.resolve("keep.txt"), "keep");
        try (BrowserServer server = server((request, workspace, jars, progress) -> {
            Files.createDirectories(workspace);
            imported.set(workspace);
            try { Files.createSymbolicLink(workspace.resolve("outside"), protectedDirectory); }
            catch (UnsupportedOperationException | IOException unavailable) { /* Windows without symlink privilege still verifies cancellation. */ }
            started.countDown();
            try { Thread.sleep(60_000); }
            finally { stopped.countDown(); }
            return fixture(workspace);
        })) {
            String id = create(server);
            assertEquals(202, send(server, "POST", "/api/sessions/" + id + "/import", TOKEN, IMPORT, null).statusCode());
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertEquals(409, upload(server, id, "job.jar", jar()).statusCode());
            assertEquals(204, send(server, "DELETE", "/api/sessions/" + id, TOKEN, null, null).statusCode());
            assertTrue(stopped.await(3, TimeUnit.SECONDS));
            awaitRemoved(imported.get().getParent());
            assertEquals("keep", Files.readString(protectedFile));
        }
        assertEquals("keep", Files.readString(protectedFile));
    }

    @Test void expiresIdleSessionsAndCancelsImportsAtTheConfiguredDeadline() throws Exception {
        CountDownLatch interrupted = new CountDownLatch(1);
        BrowserServer.Config config = new BrowserServer.Config("127.0.0.1", 0, temporary, TOKEN, 4,
                1024, 1024 * 1024, Duration.ofSeconds(2), Duration.ofMillis(100));
        try (BrowserServer server = new BrowserServer(config, (request, workspace, jars, progress) -> {
            try { Thread.sleep(60_000); }
            finally { interrupted.countDown(); }
            return fixture(workspace);
        })) {
            server.start();
            String importing = create(server);
            assertEquals(202, send(server, "POST", "/api/sessions/" + importing + "/import", TOKEN, IMPORT, null).statusCode());
            JsonNode failed = awaitStatus(server, importing, "FAILED");
            assertEquals("IMPORT_TIMEOUT", failed.path("error").path("error").asText());
            assertTrue(interrupted.await(3, TimeUnit.SECONDS));
            String idle = create(server);
            Thread.sleep(3200);
            assertEquals(404, send(server, "GET", "/api/sessions/" + idle, TOKEN, null, null).statusCode());
        }
        assertEquals(0, children(temporary));
    }

    @Test void workDirectoryHasAnExclusiveProcessLockAndCanBeReopenedAfterCloseOrBindFailure() throws Exception {
        BrowserServer.Config config = BrowserServer.Config.defaults("127.0.0.1", 0, temporary, TOKEN);
        SnapshotImporter importer = (request, workspace, jars, progress) -> fixture(workspace);
        try (BrowserServer first = new BrowserServer(config, importer)) {
            first.start();
            IOException rejected = assertThrows(IOException.class, () -> new BrowserServer(config, importer));
            assertTrue(rejected.getMessage().contains("already in use"));
            assertEquals(200, send(first, "GET", "/api/health", null, null, null).statusCode());
        }
        try (BrowserServer reopened = new BrowserServer(config, importer)) {
            reopened.start();
            assertEquals(200, send(reopened, "GET", "/api/health", null, null, null).statusCode());
        }
        try (ServerSocket occupied = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) {
            var bound = BrowserServer.Config.defaults("127.0.0.1", occupied.getLocalPort(), temporary, TOKEN);
            assertThrows(IOException.class, () -> new BrowserServer(bound, importer));
        }
        try (BrowserServer recovered = new BrowserServer(config, importer)) {
            recovered.start();
            assertEquals(200, send(recovered, "GET", "/api/health", null, null, null).statusCode());
        }
        assertEquals(0, children(temporary));
    }

    @Test void restartRemovesOnlyMarkedOrphansAndDoesNotFollowWorkspaceSymlinks() throws Exception {
        Path orphan = Files.createDirectory(temporary.resolve("server-orphan"));
        Files.writeString(orphan.resolve(BrowserServer.WORKSPACE_MARKER), BrowserServer.WORKSPACE_MARKER_CONTENT);
        Files.writeString(orphan.resolve("old-job.jar"), "old private job data");
        Path unmarked = Files.createDirectory(temporary.resolve("server-userdir"));
        Files.writeString(unmarked.resolve("keep.txt"), "keep unmarked data");
        Path invalid = Files.createDirectory(temporary.resolve("server-invalid-marker"));
        Files.writeString(invalid.resolve(BrowserServer.WORKSPACE_MARKER), "different owner");
        Path external = Files.createDirectory(temporary.resolve("external"));
        Files.writeString(external.resolve(BrowserServer.WORKSPACE_MARKER), BrowserServer.WORKSPACE_MARKER_CONTENT);
        Path externalFile = Files.writeString(external.resolve("keep.txt"), "keep external data");
        Path linked = temporary.resolve("server-external-link");
        boolean links = false;
        try {
            Files.createSymbolicLink(linked, external);
            Files.createSymbolicLink(orphan.resolve("external-link"), external);
            links = true;
        } catch (UnsupportedOperationException | IOException unsupported) { /* Optional on Windows without symlink privilege. */ }
        try (BrowserServer server = server((request, workspace, jars, progress) -> fixture(workspace))) {
            assertFalse(Files.exists(orphan));
            assertEquals("keep unmarked data", Files.readString(unmarked.resolve("keep.txt")));
            assertEquals("different owner", Files.readString(invalid.resolve(BrowserServer.WORKSPACE_MARKER)));
            assertEquals("keep external data", Files.readString(externalFile));
            if (links) assertTrue(Files.isSymbolicLink(linked));
        }
        assertEquals("keep external data", Files.readString(externalFile));
    }

    private BrowserServer server(SnapshotImporter importer) throws IOException {
        BrowserServer server = new BrowserServer(BrowserServer.Config.defaults("127.0.0.1", 0, temporary, TOKEN), importer);
        server.start();
        return server;
    }

    private String create(BrowserServer server) throws Exception {
        HttpResponse<String> response = send(server, "POST", "/api/sessions", TOKEN, null, null);
        assertEquals(201, response.statusCode(), response.body());
        return json(response).get("id").asText();
    }

    private HttpResponse<String> send(BrowserServer server, String method, String path, String token, String body, String origin) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + path)).timeout(Duration.ofSeconds(10));
        if (token != null) request.header("Authorization", "Bearer " + token);
        if (origin != null) request.header("Origin", origin);
        if (body != null) request.header("Content-Type", "application/json");
        request.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> upload(BrowserServer server, String id, String name, byte[] jar) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/api/sessions/" + id + "/jars?name=" + name))
                .header("Authorization", "Bearer " + TOKEN).header("Content-Type", "application/java-archive")
                .timeout(Duration.ofSeconds(10)).POST(HttpRequest.BodyPublishers.ofByteArray(jar)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode awaitStatus(BrowserServer server, String id, String status) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            HttpResponse<String> response = send(server, "GET", "/api/sessions/" + id, TOKEN, null, null);
            assertEquals(200, response.statusCode(), response.body());
            JsonNode state = json(response);
            if (status.equals(state.path("status").asText())) return state;
            Thread.sleep(25);
        } while (System.nanoTime() < deadline);
        fail("Session did not become " + status);
        return null;
    }

    private static void awaitRemoved(Path path) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (Files.exists(path) && System.nanoTime() < deadline) Thread.sleep(20);
        assertFalse(Files.exists(path));
    }

    private static JsonNode json(HttpResponse<String> response) throws IOException { return JSON.readTree(response.body()); }
    private static long children(Path directory) throws IOException {
        try (var files = Files.list(directory)) { return files.filter(path -> !path.getFileName().toString().equals(".flink-debug-server.lock")).count(); }
    }

    private static byte[] jar() throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (JarOutputStream output = new JarOutputStream(buffer)) {
            output.putNextEntry(new JarEntry("synthetic.txt")); output.write("fixture".getBytes()); output.closeEntry();
        }
        return buffer.toByteArray();
    }

    private static SnapshotSession fixture(Path workspace) throws Exception {
        Files.createDirectories(workspace);
        StateMetaInfoSnapshot schema = new StateMetaInfoSnapshot("messages", StateMetaInfoSnapshot.BackendStateType.KEY_VALUE,
                Map.of(KEYED_STATE_TYPE.toString(), "VALUE"), Map.of(
                NAMESPACE_SERIALIZER.toString(), VoidNamespaceSerializer.INSTANCE.snapshotConfiguration(),
                VALUE_SERIALIZER.toString(), StringSerializer.INSTANCE.snapshotConfiguration()));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputViewStreamWrapper output = new DataOutputViewStreamWrapper(bytes);
        new KeyedBackendSerializationProxy<>(StringSerializer.INSTANCE, List.of(schema), false).write(output);
        long[] offsets = new long[128];
        for (String key : List.of("alice", "bob")) {
            int group = KeyGroupRangeAssignment.assignToKeyGroup(key, 128);
            offsets[group] = bytes.size();
            output.writeShort(0);
            var composite = new SerializedCompositeKeyBuilder<>(StringSerializer.INSTANCE, 1, 64);
            composite.setKeyAndKeyGroup(key, group);
            byte[] encodedKey = composite.buildCompositeKeyNamespace(VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE);
            setMetaDataFollowsFlagInKey(encodedKey);
            BytePrimitiveArraySerializer.INSTANCE.serialize(encodedKey, output);
            DataOutputSerializer value = new DataOutputSerializer(32);
            StringSerializer.INSTANCE.serialize("hello " + key, value);
            BytePrimitiveArraySerializer.INSTANCE.serialize(value.getCopyOfBuffer(), output);
            output.writeShort(END_OF_KEY_GROUP_MARK);
        }
        Path state = Files.write(workspace.resolve("state.bin"), bytes.toByteArray());
        var handle = new KeyGroupsSavepointStateHandle(new KeyGroupRangeOffsets(new KeyGroupRange(0, 127), offsets),
                new FileStateHandle(new org.apache.flink.core.fs.Path(state.toUri()), Files.size(state)));
        OperatorState operator = new OperatorState(OPERATOR, 1, 128);
        operator.putState(0, OperatorSubtaskState.builder().setManagedKeyedState(handle).build());
        try (var metadata = Files.newOutputStream(workspace.resolve("_metadata"))) {
            Checkpoints.storeCheckpointMetadata(new CheckpointMetadata(7, List.of(operator), List.of()), metadata);
        }
        return new SnapshotInspector().open(workspace, List.of(), List.of());
    }
}
