package dev.flinkdebug.server;

import dev.flinkdebug.core.PathMapping;
import dev.flinkdebug.core.SnapshotInspector;
import dev.flinkdebug.core.SnapshotSession;
import io.minio.GetObjectArgs;
import io.minio.MinioClient;
import io.minio.StatObjectArgs;
import okhttp3.OkHttpClient;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Downloads only metadata-referenced objects, using a private, bounded local copy. */
public final class MinioSnapshotImporter implements SnapshotImporter {
    private final long maxBytes;
    private final int maxFiles;

    public MinioSnapshotImporter() { this(4L * 1024 * 1024 * 1024, 5000); }
    public MinioSnapshotImporter(long maxBytes, int maxFiles) {
        if (maxBytes < 8 || maxFiles < 1) throw new IllegalArgumentException("无效的下载资源上限");
        this.maxBytes = maxBytes;
        this.maxFiles = maxFiles;
    }

    @Override public SnapshotSession importSnapshot(ImportRequest request, Path workspace,
            List<Path> jars, Consumer<ImportProgress> progress) throws Exception {
        URI endpoint = endpoint(request.endpoint());
        String bucket = required(request.bucket(), "Bucket");
        String metadataKey = metadataKey(request.metadataKey(), bucket);
        if (request.accessKey() == null || request.accessKey().isBlank()
                || request.secretKey() == null || request.secretKey().isBlank()) {
            throw new IllegalArgumentException("请填写 MinIO Access key 和 Secret key");
        }
        // Do not follow redirects with signed requests or silently disable TLS verification.
        OkHttpClient http = new OkHttpClient.Builder().connectTimeout(15, TimeUnit.SECONDS)
                .readTimeout(30, TimeUnit.SECONDS).callTimeout(90, TimeUnit.SECONDS)
                .followRedirects(false).followSslRedirects(false).build();
        try {
            MinioClient client = MinioClient.builder().endpoint(endpoint.toString())
                    .credentials(request.accessKey(), request.secretKey())
                    .region(request.region() == null || request.region().isBlank()
                            ? "us-east-1" : request.region().trim())
                    .httpClient(http).build();
            if (!Boolean.FALSE.equals(request.pathStyle())) client.disableVirtualStyleEndpoint();
            else client.enableVirtualStyleEndpoint();
            ObjectSource source = new ObjectSource() {
                @Override public long size(String key) throws Exception {
                    return client.statObject(StatObjectArgs.builder().bucket(bucket).object(key).build()).size();
                }
                @Override public InputStream open(String key) throws Exception {
                    return client.getObject(GetObjectArgs.builder().bucket(bucket).object(key).build());
                }
            };
            return download(bucket, metadataKey, request.originalPrefix(), workspace, jars, progress, source);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw exception;
        } catch (CancellationException | ImportFailure exception) {
            throw exception;
        } catch (Exception exception) {
            // SDK exceptions can contain signed headers, credentials or full HTTP traces.
            throw new ImportFailure("MinIO 导入失败，请检查 endpoint、只读权限、路径及文件完整性");
        } finally {
            http.dispatcher().cancelAll();
            http.connectionPool().evictAll();
            http.dispatcher().executorService().shutdownNow();
        }
    }

    interface ObjectSource {
        long size(String key) throws Exception;
        InputStream open(String key) throws Exception;
    }

    SnapshotSession download(String bucket, String metadataKey, String originalPrefix, Path workspace,
            List<Path> jars, Consumer<ImportProgress> progress, ObjectSource source) throws Exception {
        safeKey(metadataKey);
        Path root = workspace.toAbsolutePath().normalize();
        Files.createDirectories(root);
        if (Files.isSymbolicLink(root)) throw new ImportFailure("工作目录不能为符号链接");
        Path objects = root.resolve("objects");
        Files.createDirectories(objects);
        Path metadata = safeTarget(objects, metadataKey);
        var mappings = new ArrayList<PathMapping>();
        mappings.add(new PathMapping("s3://" + bucket, objects));
        mappings.add(new PathMapping("s3a://" + bucket, objects));
        mappings.add(new PathMapping("s3p://" + bucket, objects));
        if (originalPrefix != null && !originalPrefix.isBlank()) {
            mappings.add(new PathMapping(originalPrefix.trim(), metadata.getParent()));
        }
        // A remote snapshot must never read arbitrary files from the server's filesystem.
        Path blocked = root.resolve("unmapped-local-paths");
        mappings.add(new PathMapping("file:/", blocked));
        mappings.add(new PathMapping("/", blocked));
        long[] totals = {0, 0};
        Set<String> downloaded = new HashSet<>();
        downloadObject(metadataKey, metadata, source, totals, downloaded, progress);
        progress.accept(new ImportProgress("METADATA", totals[0], totals[1], "正在检查快照引用"));
        List<String> referenced = new ArrayList<>();
        try (SnapshotSession initial = new SnapshotInspector().open(metadata, mappings, jars)) {
            for (var file : initial.report().files()) {
                if ("EMBEDDED".equals(file.availability()) || "UNSUPPORTED".equals(file.availability())) continue;
                if (file.localPath() == null) {
                    throw new ImportFailure("快照引用了未映射的存储位置；请使用同一 Bucket，或填写原快照目录 URI");
                }
                Path local = Path.of(file.localPath()).toAbsolutePath().normalize();
                if (!local.startsWith(objects) || "REJECTED".equals(file.availability())) {
                    throw new ImportFailure("快照包含未映射的本地路径或不安全路径；请填写原快照目录 URI");
                }
                String key = objects.relativize(local).toString().replace(java.io.File.separatorChar, '/');
                safeKey(key);
                referenced.add(key);
            }
        }
        for (String key : referenced) downloadObject(key, safeTarget(objects, key), source,
                totals, downloaded, progress);
        checkInterrupted();
        SnapshotSession ready = new SnapshotInspector().open(metadata, mappings, jars);
        if (ready.report().files().stream().anyMatch(file -> !Set.of("PRESENT", "EMBEDDED", "UNSUPPORTED")
                .contains(file.availability()))) {
            ready.close();
            throw new ImportFailure("下载完成后状态文件检查未通过；文件可能被修改或大小与 metadata 不符");
        }
        try {
            progress.accept(new ImportProgress("READY", totals[0], totals[1], "引用文件已下载并校验"));
            return ready;
        } catch (RuntimeException exception) {
            ready.close();
            throw exception;
        }
    }

    private void downloadObject(String key, Path target, ObjectSource source, long[] totals,
            Set<String> downloaded, Consumer<ImportProgress> progress) throws Exception {
        checkInterrupted();
        if (!downloaded.add(key)) return;
        if (totals[0] >= maxFiles) throw new ImportFailure("快照引用文件数量超过服务器上限");
        long size = source.size(key);
        if (size < 0 || size > maxBytes - totals[1]) throw new ImportFailure("快照下载大小超过服务器上限");
        Files.createDirectories(target.getParent());
        long copied = 0;
        long reported = 0;
        boolean complete = false;
        boolean created = false;
        try (InputStream input = source.open(key); OutputStream output = Files.newOutputStream(target,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            created = true;
            byte[] buffer = new byte[65536];
            int count;
            while ((count = input.read(buffer)) != -1) {
                checkInterrupted();
                copied += count;
                if (copied > size || copied > maxBytes - totals[1]) {
                    throw new ImportFailure("远端文件大小发生变化或超过下载上限");
                }
                output.write(buffer, 0, count);
                if (copied - reported >= 8L * 1024 * 1024) {
                    // Let the server enforce its combined disk budget and cancel a large object
                    // before the entire file has been downloaded.
                    progress.accept(new ImportProgress("DOWNLOADING", totals[0], totals[1] + copied, "正在下载快照引用文件"));
                    reported = copied;
                }
            }
            if (copied != size) throw new ImportFailure("远端文件下载不完整");
            complete = true;
        } finally {
            if (!complete && created) Files.deleteIfExists(target);
        }
        totals[0]++;
        totals[1] += copied;
        progress.accept(new ImportProgress("DOWNLOADING", totals[0], totals[1], "正在下载快照引用文件"));
    }

    static URI endpoint(String value) {
        try {
            URI uri = URI.create(required(value, "Endpoint"));
            if (!Set.of("http", "https").contains(uri.getScheme()) || uri.getHost() == null
                    || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                    || (uri.getPath() != null && !uri.getPath().isEmpty() && !"/".equals(uri.getPath()))) {
                throw new IllegalArgumentException();
            }
            return uri;
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("Endpoint 必须为 http(s)://主机[:端口]，不能包含账号、路径或查询参数");
        }
    }

    static String metadataKey(String supplied, String bucket) {
        String key = required(supplied, "快照路径");
        if (key.contains("://")) {
            URI uri;
            try { uri = URI.create(key); }
            catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("无效的 S3 快照 URI"); }
            if (!Set.of("s3", "s3a", "s3p").contains(uri.getScheme()) || !bucket.equals(uri.getHost())
                    || uri.getRawQuery() != null || uri.getRawFragment() != null || uri.getRawUserInfo() != null) {
                throw new IllegalArgumentException("S3 快照 URI 的 Bucket 必须与填写值一致");
            }
            key = uri.getPath();
        }
        while (key.startsWith("/")) key = key.substring(1);
        while (key.endsWith("/")) key = key.substring(0, key.length() - 1);
        if (!key.equals("_metadata") && !key.endsWith("/_metadata")) key += "/_metadata";
        safeKey(key);
        return key;
    }

    static void safeKey(String key) {
        if (key.isBlank() || key.length() > 4096 || key.startsWith("/") || key.indexOf('\\') >= 0
                || key.chars().anyMatch(c -> c < 32 || c == 127)) throw new IllegalArgumentException("无效的对象路径");
        for (String part : key.split("/", -1)) {
            if (part.isEmpty() || part.equals(".") || part.equals("..") || part.indexOf(':') >= 0) {
                throw new IllegalArgumentException("对象路径包含不安全的目录片段");
            }
        }
    }

    private static Path safeTarget(Path root, String key) throws IOException {
        safeKey(key);
        Path target = root.resolve(key).normalize();
        if (!target.startsWith(root)) throw new ImportFailure("对象路径越过工作目录");
        for (Path parent = target; parent != null && parent.startsWith(root); parent = parent.getParent()) {
            if (Files.isSymbolicLink(parent)) throw new ImportFailure("下载路径不能包含符号链接");
        }
        return target;
    }

    private static String required(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException("请填写 " + name);
        return value.trim();
    }
    private static void checkInterrupted() throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("导入已取消");
    }
    public static final class ImportFailure extends IOException {
        public ImportFailure(String message) { super(message); }
    }
}
