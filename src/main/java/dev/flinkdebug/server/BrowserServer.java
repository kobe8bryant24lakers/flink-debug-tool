package dev.flinkdebug.server;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.flinkdebug.core.DataPreviewService;
import dev.flinkdebug.core.PreviewRequest;
import dev.flinkdebug.core.PreviewReport;
import dev.flinkdebug.core.SnapshotSession;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.jar.JarFile;

/** Single-token browser service for trusted teams; uploaded job JARs run as trusted code. */
public final class BrowserServer implements AutoCloseable {
    static final String WORKSPACE_MARKER = ".flink-debug-workspace";
    static final String WORKSPACE_MARKER_CONTENT = "flink-debug-tool-workspace-v1\n";
    private static final int JSON_LIMIT = 64 * 1024;
    private static final long PREVIEW_TIMEOUT_SECONDS = 120;
    private static final ObjectMapper JSON = jsonMapper();

    /** Preserve timer/TTL longs beyond JavaScript's exact integer range, including sentinel timestamps. */
    static ObjectMapper jsonMapper() {
        return new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES).disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .addMixIn(PreviewReport.StateEntry.class, EntryJson.class);
    }

    private abstract static class EntryJson {
        @JsonSerialize(using = ToStringSerializer.class) abstract Long timerTimestamp();
        @JsonSerialize(using = ToStringSerializer.class) abstract Long ttlTimestamp();
    }
    private static final String IMPORT_FAILURE = "Snapshot import failed. Check endpoint, credentials, object keys, and required files.";

    public record Config(String bind, int port, Path workDirectory, String token, int maxSessions,
                         long maxJarBytes, long maxDiskBytes, Duration sessionTtl, Duration importTimeout) {
        public Config {
            if (bind == null || bind.isBlank() || port < 0 || port > 65535) throw new IllegalArgumentException("Invalid server bind address or port");
            if (workDirectory == null || token == null || token.length() < 16) throw new IllegalArgumentException("FLINK_DEBUG_TOKEN must contain at least 16 characters");
            if (maxSessions < 1 || maxSessions > 4 || maxJarBytes < 1 || maxDiskBytes < maxJarBytes) throw new IllegalArgumentException("Invalid server capacity limits");
            if (sessionTtl == null || sessionTtl.isZero() || sessionTtl.isNegative()
                    || importTimeout == null || importTimeout.isZero() || importTimeout.isNegative()) throw new IllegalArgumentException("Invalid server time limits");
            workDirectory = workDirectory.toAbsolutePath().normalize();
        }

        public static Config defaults(String bind, int port, Path workDirectory, String token) {
            return new Config(bind, port, workDirectory, token, 4, 200L * 1024 * 1024,
                    4L * 1024 * 1024 * 1024, Duration.ofMinutes(30), Duration.ofMinutes(15));
        }

        @Override public String toString() { return "BrowserServer.Config[redacted]"; }
    }

    private enum Status { CREATED, IMPORTING, READY, FAILED }
    private record ErrorBody(String error, String message) {}
    private record PreviewBody(String operatorId, int subtask, Integer limit, Long offset, String stateName,
                               String keyContains, String valueContains, String mapKeyContains, Long timerFrom, Long timerTo) {
        PreviewRequest request() {
            if (operatorId == null || !operatorId.matches("[a-fA-F0-9]{32}")) throw new IllegalArgumentException("Invalid operator ID");
            return new PreviewRequest(limit == null ? 200 : limit, offset == null ? 0 : offset, stateName,
                    keyContains, valueContains, mapKeyContains, timerFrom, timerTo);
        }
    }

    private static final class ApiError extends RuntimeException {
        final int status;
        final String code;
        ApiError(int status, String code, String message) { super(message); this.status = status; this.code = code; }
    }

    private static final class Session {
        final String id;
        final Path directory;
        final List<Path> jars = new ArrayList<>();
        final AtomicBoolean operation = new AtomicBoolean();
        final AtomicBoolean closed = new AtomicBoolean();
        final AtomicBoolean cleanupQueued = new AtomicBoolean();
        volatile Status status = Status.CREATED;
        volatile long lastAccess = System.nanoTime();
        volatile long importStarted;
        volatile SnapshotImporter.ImportProgress progress;
        volatile SnapshotSession snapshot;
        volatile Future<?> task;
        volatile ErrorBody error;
        Session(String id, Path directory) { this.id = id; this.directory = directory; }
    }

    private final Config config;
    private final SnapshotImporter importer;
    private final HttpServer server;
    private final Path ownedDirectory;
    private final FileChannel workspaceLockChannel;
    private final FileLock workspaceLock;
    private final byte[] token;
    private final Map<String, Session> sessions = new ConcurrentHashMap<>();
    private final ExecutorService handlers = Executors.newFixedThreadPool(8, threads("http"));
    private final ExecutorService workers = Executors.newFixedThreadPool(4, threads("work"));
    private final ExecutorService cleaners = Executors.newFixedThreadPool(4, threads("cleanup"));
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(threads("expiry"));
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object capacityLock = new Object();

    public BrowserServer(Config config, SnapshotImporter importer) throws IOException {
        this.config = config;
        this.importer = importer;
        token = config.token().getBytes(StandardCharsets.UTF_8);
        Files.createDirectories(config.workDirectory());
        FileChannel lockChannel = FileChannel.open(config.workDirectory().resolve(".flink-debug-server.lock"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
        FileLock lock = null;
        Path owned = null;
        HttpServer created = null;
        try {
            try { lock = lockChannel.tryLock(); }
            catch (OverlappingFileLockException occupied) { throw new IOException("The server work directory is already in use."); }
            if (lock == null) throw new IOException("The server work directory is already in use.");
            clearOrphanedWorkspaces(config.workDirectory());
            owned = Files.createTempDirectory(config.workDirectory(), "server-");
            privateDirectory(owned);
            Files.writeString(owned.resolve(WORKSPACE_MARKER), WORKSPACE_MARKER_CONTENT,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            created = HttpServer.create(new InetSocketAddress(config.bind(), config.port()), 32);
            created.setExecutor(handlers);
            created.createContext("/", this::handle);
        } catch (IOException | RuntimeException | Error failure) {
            if (created != null) created.stop(0);
            if (owned != null) {
                try { deleteTree(owned); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
            }
            if (lock != null) {
                try { lock.release(); } catch (IOException release) { failure.addSuppressed(release); }
            }
            try { lockChannel.close(); } catch (IOException release) { failure.addSuppressed(release); }
            throw failure;
        }
        ownedDirectory = owned;
        workspaceLockChannel = lockChannel;
        workspaceLock = lock;
        server = created;
    }

    private static void clearOrphanedWorkspaces(Path workDirectory) throws IOException {
        try (var children = Files.list(workDirectory)) {
            for (Path candidate : children.filter(path -> path.getFileName().toString().startsWith("server-")).toList()) {
                if (!Files.isDirectory(candidate, LinkOption.NOFOLLOW_LINKS)) continue;
                Path marker = candidate.resolve(WORKSPACE_MARKER);
                if (!Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS)
                        || Files.size(marker) != WORKSPACE_MARKER_CONTENT.getBytes(StandardCharsets.UTF_8).length) continue;
                if (MessageDigest.isEqual(WORKSPACE_MARKER_CONTENT.getBytes(StandardCharsets.UTF_8), Files.readAllBytes(marker))) deleteTree(candidate);
            }
        }
    }

    public void start() {
        if (closed.get()) throw new IllegalStateException("Server is closed");
        server.start();
        scheduler.scheduleWithFixedDelay(this::maintain, 1, 1, TimeUnit.SECONDS);
    }

    public int port() { return server.getAddress().getPort(); }
    public void awaitTermination() throws InterruptedException { stopped.await(); }

    private static ThreadFactory threads(String kind) {
        return task -> { Thread thread = new Thread(task, "flink-debug-" + kind); thread.setDaemon(true); return thread; };
    }

    private void handle(HttpExchange exchange) {
        try (exchange) {
            secureHeaders(exchange);
            try {
                String path = exchange.getRequestURI().getPath();
                if ("/api/health".equals(path)) {
                    method(exchange, "GET");
                    json(exchange, 200, Map.of("status", "ok"));
                    return;
                }
                if (path.startsWith("/api/")) {
                    authorize(exchange);
                    origin(exchange);
                    routeApi(exchange, path);
                } else {
                    method(exchange, "GET");
                    staticResource(exchange, path);
                }
            } catch (ApiError failure) {
                json(exchange, failure.status, new ErrorBody(failure.code, failure.getMessage()));
            } catch (Exception failure) {
                // Never include request data, JAR exceptions, endpoint URLs, or credential-bearing SDK messages.
                json(exchange, 500, new ErrorBody("INTERNAL_ERROR", "The server could not complete the request."));
            }
        } catch (IOException disconnected) {
            // A disconnected browser has no response stream; no request content is logged.
        }
    }

    private void routeApi(HttpExchange exchange, String path) throws Exception {
        if ("/api/sessions".equals(path)) {
            method(exchange, "POST");
            Session session;
            synchronized (capacityLock) {
                if (sessions.size() >= config.maxSessions()) throw new ApiError(429, "SESSION_LIMIT", "The server has reached its session limit. Close an unused session and retry.");
                checkDisk();
                String id = UUID.randomUUID().toString();
                Path directory = Files.createDirectory(ownedDirectory.resolve(id));
                privateDirectory(directory);
                session = new Session(id, directory);
                sessions.put(id, session);
            }
            json(exchange, 201, state(session, false));
            return;
        }
        String[] parts = path.split("/", -1);
        if (parts.length < 4 || !"api".equals(parts[1]) || !"sessions".equals(parts[2])
                || !parts[3].matches("[a-f0-9-]{36}")) throw new ApiError(404, "NOT_FOUND", "Resource not found.");
        Session session = sessions.get(parts[3]);
        if (session == null || session.closed.get()) throw new ApiError(404, "SESSION_NOT_FOUND", "The session is closed or expired.");
        session.lastAccess = System.nanoTime();
        if (parts.length == 4) {
            if ("GET".equals(exchange.getRequestMethod())) json(exchange, 200, state(session, true));
            else if ("DELETE".equals(exchange.getRequestMethod())) {
                remove(session);
                exchange.sendResponseHeaders(204, -1);
            } else throw new ApiError(405, "METHOD_NOT_ALLOWED", "Unsupported request method.");
        } else if (parts.length == 5 && "jars".equals(parts[4])) {
            method(exchange, "POST");
            upload(exchange, session);
        } else if (parts.length == 5 && "import".equals(parts[4])) {
            method(exchange, "POST");
            startImport(exchange, session);
        } else if (parts.length == 5 && "preview".equals(parts[4])) {
            method(exchange, "POST");
            preview(exchange, session);
        } else throw new ApiError(404, "NOT_FOUND", "Resource not found.");
    }

    private Map<String, Object> state(Session session, boolean details) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", session.id);
        body.put("status", session.status.name());
        if (details) {
            if (session.progress != null) body.put("progress", session.progress);
            if (session.error != null) body.put("error", session.error);
            if (session.status == Status.READY && session.snapshot != null) body.put("report", session.snapshot.report());
        }
        return body;
    }

    private void upload(HttpExchange exchange, Session session) throws Exception {
        if (!session.operation.compareAndSet(false, true)) throw busy();
        Path target = null;
        boolean keep = false;
        boolean wrote = false;
        try {
            created(session);
            String query = exchange.getRequestURI().getRawQuery();
            if (query == null || !query.startsWith("name=") || query.indexOf('&') >= 0) throw new ApiError(400, "INVALID_FILENAME", "Supply one JAR name.");
            String name;
            try { name = URLDecoder.decode(query.substring(5), StandardCharsets.UTF_8); }
            catch (IllegalArgumentException invalid) { throw new ApiError(400, "INVALID_FILENAME", "Invalid JAR name."); }
            if (!name.matches("[\\p{L}\\p{N}][\\p{L}\\p{N} ._-]{0,119}\\.[jJ][aA][rR]") || name.contains("..")) throw new ApiError(400, "INVALID_FILENAME", "JAR names must be safe basenames ending in .jar.");
            contentLength(exchange, config.maxJarBytes());
            Path directory = Files.createDirectories(session.directory.resolve("jars"));
            target = directory.resolve(name);
            if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) throw new ApiError(409, "JAR_EXISTS", "A JAR with that name already exists.");
            if (session.jars.size() >= 16) throw new ApiError(429, "JAR_LIMIT", "A session can load at most 16 job or dependency JARs.");
            long size = 0;
            try (OutputStream output = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                wrote = true;
                byte[] buffer = new byte[64 * 1024];
                int read;
                while ((read = exchange.getRequestBody().read(buffer)) >= 0) {
                    if (session.closed.get() || Thread.currentThread().isInterrupted()) throw new IOException("Upload cancelled");
                    if (read == 0) continue;
                    size += read;
                    if (size > config.maxJarBytes()) throw new ApiError(413, "PAYLOAD_TOO_LARGE", "The uploaded JAR exceeds the server limit.");
                    synchronized (capacityLock) {
                        if (diskBytes() > config.maxDiskBytes() - read) throw new ApiError(413, "DISK_LIMIT", "The server disk limit has been reached.");
                        output.write(buffer, 0, read);
                    }
                }
            }
            try (JarFile jar = new JarFile(target.toFile())) {
                if (!jar.entries().hasMoreElements()) throw new IOException("Empty JAR");
            } catch (IOException invalid) { throw new ApiError(400, "INVALID_JAR", "The upload is not a readable nonempty JAR."); }
            session.jars.add(target);
            keep = true;
            json(exchange, 201, Map.of("name", name, "size", size));
        } finally {
            if (!keep && wrote) Files.deleteIfExists(target);
            session.operation.set(false);
            if (session.closed.get()) scheduleCleanup(session);
        }
    }

    private void startImport(HttpExchange exchange, Session session) throws Exception {
        SnapshotImporter.ImportRequest request = readJson(exchange, SnapshotImporter.ImportRequest.class);
        if (!session.operation.compareAndSet(false, true)) throw busy();
        try {
            created(session);
            validateImport(request);
            checkDisk();
            session.status = Status.IMPORTING;
            session.importStarted = System.nanoTime();
            session.progress = new SnapshotImporter.ImportProgress("STARTING", 0, 0, "Preparing snapshot import.");
            submit(session, () -> {
                SnapshotSession imported = null;
                try {
                    imported = importer.importSnapshot(request, session.directory.resolve("snapshot"), List.copyOf(session.jars), update -> {
                        if (session.closed.get() || Thread.currentThread().isInterrupted()) throw new CancellationException();
                        try { checkDisk(); }
                        catch (IOException unavailable) { throw new IllegalStateException("Workspace unavailable"); }
                        // Importer messages can contain object keys; expose counts and a fixed phase label only.
                        String phase = update.phase() != null && update.phase().matches("[A-Z_]{1,32}") ? update.phase() : "IMPORTING";
                        session.progress = new SnapshotImporter.ImportProgress(phase, Math.max(0, update.files()), Math.max(0, update.bytes()), "Importing snapshot objects.");
                    });
                    if (imported == null) throw new IOException("Importer returned no snapshot");
                    imported.configurePreviewDirectory(session.directory.resolve("cache"));
                    checkDisk();
                    synchronized (session) {
                        if (session.closed.get() || Thread.currentThread().isInterrupted() || session.status != Status.IMPORTING) return null;
                        session.snapshot = imported;
                        imported = null;
                        session.status = Status.READY;
                    }
                } catch (Exception | LinkageError failure) {
                    if (!session.closed.get() && session.status == Status.IMPORTING) {
                        String message = failure instanceof MinioSnapshotImporter.ImportFailure ? failure.getMessage() : IMPORT_FAILURE;
                        fail(session, "IMPORT_FAILED", message);
                    }
                } finally {
                    if (imported != null) closeSnapshot(imported);
                }
                return null;
            });
            json(exchange, 202, Map.of("id", session.id, "status", "IMPORTING"));
        } catch (Exception failure) {
            session.operation.set(false);
            throw failure;
        }
    }

    private void preview(HttpExchange exchange, Session session) throws Exception {
        PreviewBody body = readJson(exchange, PreviewBody.class);
        PreviewRequest request;
        try { request = body.request(); }
        catch (IllegalArgumentException invalid) { throw new ApiError(400, "INVALID_QUERY", "Invalid operator, subtask, page size, offset, or timer range."); }
        if (!session.operation.compareAndSet(false, true)) throw busy();
        boolean submitted = false;
        try {
            if (session.closed.get() || session.status != Status.READY || session.snapshot == null) throw new ApiError(409, "INVALID_STATE", "Wait for the snapshot to become READY.");
            long referenced = session.snapshot.report().files().stream()
                    .filter(file -> body.operatorId().equalsIgnoreCase(file.operatorId()) && body.subtask() == file.subtask()
                            && "managed-keyed".equals(file.category()) && file.actualBytes() != null)
                    .mapToLong(file -> file.actualBytes()).sum();
            long existingCopy = directoryBytes(session.directory.resolve("cache"));
            if (diskBytes() > config.maxDiskBytes() - Math.max(0, referenced - existingCopy)) {
                throw new ApiError(413, "DISK_LIMIT", "The server needs more free disk space for a private RocksDB preview copy.");
            }
            Future<?> task = submit(session, () -> new DataPreviewService().preview(session.snapshot, body.operatorId(), body.subtask(), request));
            submitted = true;
            try {
                Object report = task.get(PREVIEW_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                checkDisk();
                json(exchange, 200, report);
            } catch (TimeoutException timeout) {
                task.cancel(true);
                throw new ApiError(504, "PREVIEW_TIMEOUT", "The preview timed out. Use a narrower state or filter.");
            } catch (CancellationException cancelled) { throw new ApiError(409, "CANCELLED", "The session operation was cancelled."); }
            catch (ExecutionException failed) {
                if (failed.getCause() instanceof IllegalArgumentException) throw new ApiError(400, "INVALID_QUERY", "The requested operator or subtask is invalid.");
                throw new ApiError(500, "PREVIEW_FAILED", "The state preview could not be completed.");
            }
        } catch (RejectedExecutionException rejected) {
            throw busy();
        } finally {
            if (!submitted) finished(session);
        }
    }

    private static void validateImport(SnapshotImporter.ImportRequest request) {
        if (request.endpoint() == null || request.endpoint().isBlank() || request.accessKey() == null || request.accessKey().isBlank()
                || request.secretKey() == null || request.secretKey().isBlank() || request.bucket() == null || request.bucket().isBlank()
                || request.metadataKey() == null || request.metadataKey().isBlank()) throw new ApiError(400, "INVALID_IMPORT", "Endpoint, credentials, bucket, and metadataKey are required.");
        try {
            URI endpoint = URI.create(request.endpoint());
            if (!List.of("http", "https").contains(endpoint.getScheme()) || endpoint.getHost() == null
                    || endpoint.getUserInfo() != null || endpoint.getQuery() != null || endpoint.getFragment() != null) throw new IllegalArgumentException();
        } catch (IllegalArgumentException invalid) { throw new ApiError(400, "INVALID_IMPORT", "Supply an HTTP or HTTPS S3 endpoint without embedded credentials."); }
    }

    private static void created(Session session) {
        if (session.closed.get() || session.status != Status.CREATED) throw new ApiError(409, "INVALID_STATE", "JAR upload and import are only allowed before import starts.");
    }

    private static ApiError busy() { return new ApiError(409, "BUSY", "Another operation is running in this session."); }

    private <T> Future<T> submit(Session session, Callable<T> operation) {
        AtomicBoolean started = new AtomicBoolean();
        FutureTask<T> task = new FutureTask<>(() -> {
            started.set(true);
            try { return operation.call(); }
            finally { finished(session); }
        }) {
            @Override protected void done() { if (!started.get()) finished(session); }
        };
        session.task = task;
        workers.execute(task);
        if (session.closed.get()) task.cancel(true);
        return task;
    }

    private void finished(Session session) {
        session.operation.set(false);
        if (session.closed.get()) scheduleCleanup(session);
    }

    private void fail(Session session, String code, String message) {
        session.error = new ErrorBody(code, message);
        session.status = Status.FAILED;
    }

    private void maintain() {
        if (closed.get()) return;
        long now = System.nanoTime();
        for (Session session : sessions.values()) {
            if (session.closed.get()) scheduleCleanup(session);
            else if (now - session.lastAccess > config.sessionTtl().toNanos()) remove(session);
            else if (session.status == Status.IMPORTING && now - session.importStarted > config.importTimeout().toNanos()) {
                fail(session, "IMPORT_TIMEOUT", "The snapshot import timed out. Close the session and retry with a smaller snapshot.");
                Future<?> task = session.task;
                if (task != null) task.cancel(true);
            }
        }
        try { checkDisk(); }
        catch (ApiError | IOException exceeded) {
            for (Session session : sessions.values()) {
                if (session.status == Status.IMPORTING) {
                    fail(session, "DISK_LIMIT", "The server disk limit has been reached. Close unused sessions.");
                    Future<?> task = session.task;
                    if (task != null) task.cancel(true);
                }
            }
        }
    }

    private void remove(Session session) {
        if (!session.closed.compareAndSet(false, true)) return;
        Future<?> task = session.task;
        if (task != null) task.cancel(true);
        scheduleCleanup(session);
    }

    private void scheduleCleanup(Session session) {
        if (session.operation.get() || !session.cleanupQueued.compareAndSet(false, true)) return;
        try {
            cleaners.execute(() -> {
                try {
                    synchronized (session) {
                        if (session.snapshot != null) { closeSnapshot(session.snapshot); session.snapshot = null; }
                        try {
                            deleteTree(session.directory);
                            sessions.remove(session.id, session);
                        } catch (IOException failure) { /* Expiry maintenance retries any held files. */ }
                    }
                } finally { session.cleanupQueued.set(false); }
            });
        } catch (RejectedExecutionException ignored) { session.cleanupQueued.set(false); /* Server shutdown performs final cleanup. */ }
    }

    private static void closeSnapshot(SnapshotSession snapshot) {
        try { snapshot.close(); } catch (IOException ignored) { /* No source state may be discarded. */ }
    }

    private void checkDisk() throws IOException {
        if (diskBytes() > config.maxDiskBytes()) throw new ApiError(413, "DISK_LIMIT", "The server disk limit has been reached.");
    }

    private long diskBytes() throws IOException {
        return directoryBytes(ownedDirectory);
    }

    private long directoryBytes(Path root) throws IOException {
        if (!Files.exists(root, LinkOption.NOFOLLOW_LINKS)) return 0;
        long[] size = {0};
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                if (attributes.isRegularFile()) size[0] = Math.addExact(size[0], attributes.size());
                return size[0] > config.maxDiskBytes() ? FileVisitResult.TERMINATE : FileVisitResult.CONTINUE;
            }
            @Override public FileVisitResult visitFileFailed(Path file, IOException exception) throws IOException {
                if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return FileVisitResult.CONTINUE;
                throw exception;
            }
            @Override public FileVisitResult postVisitDirectory(Path directory, IOException exception) throws IOException {
                if (exception != null && Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) throw exception;
                return FileVisitResult.CONTINUE;
            }
        });
        return size[0];
    }

    private void authorize(HttpExchange exchange) {
        String supplied = exchange.getRequestHeaders().getFirst("Authorization");
        byte[] value = supplied != null && supplied.startsWith("Bearer ") ? supplied.substring(7).getBytes(StandardCharsets.UTF_8) : new byte[0];
        if (!MessageDigest.isEqual(token, value)) {
            exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer");
            throw new ApiError(401, "UNAUTHORIZED", "A valid server token is required.");
        }
    }

    private static void origin(HttpExchange exchange) {
        String origin = exchange.getRequestHeaders().getFirst("Origin");
        if (origin == null) return;
        try {
            URI value = URI.create(origin);
            URI host = URI.create(value.getScheme() + "://" + exchange.getRequestHeaders().getFirst("Host"));
            int port = value.getPort() < 0 ? "https".equals(value.getScheme()) ? 443 : 80 : value.getPort();
            int hostPort = host.getPort() < 0 ? "https".equals(value.getScheme()) ? 443 : 80 : host.getPort();
            if (!List.of("http", "https").contains(value.getScheme()) || value.getHost() == null || host.getHost() == null
                    || !value.getHost().equalsIgnoreCase(host.getHost()) || port != hostPort || value.getUserInfo() != null
                    || value.getQuery() != null || value.getFragment() != null || value.getPath() != null && !value.getPath().isEmpty()) throw new IllegalArgumentException();
        } catch (IllegalArgumentException invalid) { throw new ApiError(403, "ORIGIN_REJECTED", "Cross-origin requests are not allowed."); }
    }

    private static void secureHeaders(HttpExchange exchange) {
        var headers = exchange.getResponseHeaders();
        headers.set("X-Content-Type-Options", "nosniff");
        headers.set("Referrer-Policy", "no-referrer");
        headers.set("Cache-Control", "no-store");
        headers.set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
    }

    private static void method(HttpExchange exchange, String expected) {
        if (!expected.equals(exchange.getRequestMethod())) throw new ApiError(405, "METHOD_NOT_ALLOWED", "Unsupported request method.");
    }

    private static long contentLength(HttpExchange exchange, long limit) {
        String length = exchange.getRequestHeaders().getFirst("Content-Length");
        if (length == null) return -1;
        try {
            long value = Long.parseLong(length);
            if (value < 0) throw new NumberFormatException();
            if (value > limit) throw new ApiError(413, "PAYLOAD_TOO_LARGE", "The request exceeds the server limit.");
            return value;
        } catch (NumberFormatException invalid) { throw new ApiError(400, "INVALID_REQUEST", "Invalid content length."); }
    }

    private static <T> T readJson(HttpExchange exchange, Class<T> type) throws IOException {
        String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
        if (contentType == null || !contentType.toLowerCase(Locale.ROOT).startsWith("application/json")) throw new ApiError(415, "UNSUPPORTED_MEDIA_TYPE", "Use application/json.");
        long declaredLength = contentLength(exchange, Long.MAX_VALUE);
        if (declaredLength > JSON_LIMIT) {
            // Leave at most the JDK's bounded drain budget unread for slightly oversized JSON.
            // Huge bodies are rejected immediately; never drain an arbitrary upload.
            if (declaredLength <= 2L * JSON_LIMIT) exchange.getRequestBody().readNBytes(JSON_LIMIT + 1);
            throw new ApiError(413, "PAYLOAD_TOO_LARGE", "The JSON request exceeds the server limit.");
        }
        byte[] bytes = exchange.getRequestBody().readNBytes(JSON_LIMIT + 1);
        if (bytes.length > JSON_LIMIT) throw new ApiError(413, "PAYLOAD_TOO_LARGE", "The JSON request exceeds the server limit.");
        try {
            T value = JSON.readValue(bytes, type);
            if (value == null) throw new ApiError(400, "INVALID_JSON", "Supply a JSON object.");
            return value;
        } catch (JsonProcessingException invalid) { throw new ApiError(400, "INVALID_JSON", "The JSON request is invalid."); }
    }

    private static void json(HttpExchange exchange, int status, Object value) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        // Rejections may leave request bytes unread: do not advertise a reusable connection.
        if (status >= 400) exchange.getResponseHeaders().set("Connection", "close");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static void staticResource(HttpExchange exchange, String path) throws IOException {
        if ("/".equals(path) || "/web/".equals(path)) path = "/index.html";
        else if (path.startsWith("/web/")) path = path.substring(4);
        if (!path.matches("/[a-zA-Z0-9_./-]+") || path.contains("..")) throw new ApiError(404, "NOT_FOUND", "Resource not found.");
        String extension = path.substring(path.lastIndexOf('.') + 1);
        String contentType = switch (extension) {
            case "html" -> "text/html; charset=utf-8";
            case "js" -> "text/javascript; charset=utf-8";
            case "css" -> "text/css; charset=utf-8";
            case "svg" -> "image/svg+xml";
            case "png" -> "image/png";
            case "ico" -> "image/x-icon";
            default -> null;
        };
        if (contentType == null) throw new ApiError(404, "NOT_FOUND", "Resource not found.");
        try (InputStream resource = BrowserServer.class.getResourceAsStream("/web" + path)) {
            if (resource == null) throw new ApiError(404, "NOT_FOUND", "Resource not found.");
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.sendResponseHeaders(200, 0);
            resource.transferTo(exchange.getResponseBody());
        }
    }

    private static void privateDirectory(Path directory) throws IOException {
        if (Files.getFileStore(directory).supportsFileAttributeView("posix")) Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root, LinkOption.NOFOLLOW_LINKS)) return;
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override public FileVisitResult visitFile(Path path, BasicFileAttributes attrs) throws IOException { Files.deleteIfExists(path); return FileVisitResult.CONTINUE; }
            @Override public FileVisitResult postVisitDirectory(Path path, IOException error) throws IOException {
                if (error != null) throw error;
                Files.deleteIfExists(path);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        server.stop(0);
        scheduler.shutdownNow();
        sessions.values().forEach(this::remove);
        workers.shutdownNow();
        handlers.shutdownNow();
        try {
            workers.awaitTermination(10, TimeUnit.SECONDS);
            sessions.values().forEach(this::scheduleCleanup);
            cleaners.shutdown();
            cleaners.awaitTermination(10, TimeUnit.SECONDS);
            deleteTree(ownedDirectory);
        } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        catch (IOException ignored) { /* A surviving trusted-code operation can retain a temporary file. */ }
        finally {
            cleaners.shutdownNow();
            try { workspaceLock.release(); } catch (IOException ignored) { /* Channel close also releases the process lock. */ }
            try { workspaceLockChannel.close(); } catch (IOException ignored) { /* No request data is logged. */ }
            stopped.countDown();
        }
    }
}
