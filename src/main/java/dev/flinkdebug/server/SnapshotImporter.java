package dev.flinkdebug.server;

import dev.flinkdebug.core.SnapshotSession;

import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

/** Imports referenced snapshot objects into a private workspace; implementations must honor interruption. */
@FunctionalInterface
public interface SnapshotImporter {
    SnapshotSession importSnapshot(ImportRequest request, Path workspace, List<Path> jars,
                                   Consumer<ImportProgress> progress) throws Exception;

    record ImportRequest(String endpoint, String accessKey, String secretKey, String region,
                         String bucket, String metadataKey, Boolean pathStyle, String originalPrefix) {
        public ImportRequest(String endpoint, String accessKey, String secretKey, String region,
                             String bucket, String metadataKey, Boolean pathStyle) {
            this(endpoint, accessKey, secretKey, region, bucket, metadataKey, pathStyle, null);
        }

        /** Credentials must never appear in logs, including accidental record logging. */
        @Override public String toString() { return "ImportRequest[redacted]"; }
    }

    record ImportProgress(String phase, long files, long bytes, String message) {}
}
