import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.MapSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.flink.runtime.checkpoint.CheckpointProperties;
import org.apache.flink.runtime.checkpoint.CheckpointRetentionPolicy;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.IncrementalKeyedStateHandle.HandleAndLocalPath;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.KeyedBackendSerializationProxy;
import org.apache.flink.runtime.state.SerializedCompositeKeyBuilder;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;
import org.apache.flink.streaming.api.operators.TimerHeapInternalTimer;
import org.apache.flink.streaming.api.operators.TimerSerializer;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteOptions;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot.CommonOptionsKeys.KEYED_STATE_TYPE;
import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot.CommonSerializerKeys.NAMESPACE_SERIALIZER;
import static org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot.CommonSerializerKeys.VALUE_SERIALIZER;

/** Synthetic native checkpoint for end-to-end testing; no running cluster or business data is used.
 * Run: java --class-path /path/to/fat.jar scripts/fixtures/IncrementalFixture.java /new/output-directory
 */
class IncrementalFixture {
    private static final int MAX_PARALLELISM = 128;
    private static final OperatorID OPERATOR = new OperatorID(41, 42);
    private static final String TIMER_STATE = "_timer_state/event_fixture";
    private static final TimerSerializer<String, VoidNamespace> TIMERS =
            new TimerSerializer<>(StringSerializer.INSTANCE, VoidNamespaceSerializer.INSTANCE);

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Supply one new output directory");
        Path root = Path.of(args[0]).toAbsolutePath().normalize();
        if (Files.exists(root, LinkOption.NOFOLLOW_LINKS)) throw new IllegalArgumentException("Output directory must not already exist");
        Files.createDirectories(root);
        List<StateMetaInfoSnapshot> schemas = List.of(
                keyed("messages", "VALUE", StringSerializer.INSTANCE.snapshotConfiguration()),
                keyed("order-map", "MAP", new MapSerializer<>(StringSerializer.INSTANCE, LongSerializer.INSTANCE).snapshotConfiguration()),
                new StateMetaInfoSnapshot(TIMER_STATE, StateMetaInfoSnapshot.BackendStateType.PRIORITY_QUEUE,
                        Map.of(), Map.of(VALUE_SERIALIZER.toString(), TIMERS.snapshotConfiguration())));
        Path database = Files.createTempDirectory("flink-native-fixture-");
        Path checkpoint = root.resolve("rocks-checkpoint");
        try {
            createCheckpoint(database, checkpoint, schemas);
        } finally {
            deleteTree(database);
        }

        Path sharedDirectory = Files.createDirectory(root.resolve("shared"));
        Path privateDirectory = Files.createDirectory(root.resolve("private"));
        List<HandleAndLocalPath> shared = new ArrayList<>();
        List<HandleAndLocalPath> privateFiles = new ArrayList<>();
        try (var files = Files.list(checkpoint)) {
            for (Path file : files.sorted().toList()) {
                if (!Files.isRegularFile(file)) throw new IOException("Unexpected RocksDB checkpoint entry");
                String name = file.getFileName().toString();
                boolean table = name.endsWith(".sst");
                Path target = Files.move(file, (table ? sharedDirectory : privateDirectory).resolve(name));
                HandleAndLocalPath reference = HandleAndLocalPath.of(fileHandle(target), name);
                (table ? shared : privateFiles).add(reference);
            }
        }
        Files.delete(checkpoint);
        if (shared.isEmpty() || privateFiles.isEmpty()) throw new IOException("RocksDB did not produce SST and manifest files");
        Path backendMetadata = root.resolve("backend-meta.bin");
        try (OutputStream output = Files.newOutputStream(backendMetadata)) {
            new KeyedBackendSerializationProxy<>(StringSerializer.INSTANCE, schemas, false)
                    .write(new DataOutputViewStreamWrapper(output));
        }
        var handle = new IncrementalRemoteKeyedStateHandle(UUID.randomUUID(), new KeyGroupRange(0, MAX_PARALLELISM - 1),
                42L, shared, privateFiles, fileHandle(backendMetadata));
        OperatorState operator = new OperatorState(OPERATOR, 1, MAX_PARALLELISM);
        operator.putState(0, OperatorSubtaskState.builder().setManagedKeyedState(handle).build());
        var metadata = new CheckpointMetadata(42L, List.of(operator), List.of(),
                CheckpointProperties.forCheckpoint(CheckpointRetentionPolicy.NEVER_RETAIN_AFTER_TERMINATION));
        try (OutputStream output = Files.newOutputStream(root.resolve("_metadata"))) {
            Checkpoints.storeCheckpointMetadata(metadata, output);
        }
        System.out.println(new ObjectMapper().writeValueAsString(Map.of(
                "metadata", root.resolve("_metadata").toString(),
                "originalPrefix", new org.apache.flink.core.fs.Path(root.toUri()).toString(),
                "operatorId", OPERATOR.toHexString(), "checkpointId", 42, "subtask", 0,
                "schemas", List.of("messages", "order-map", TIMER_STATE), "rows", 6)));
    }

    private static void createCheckpoint(Path database, Path checkpoint, List<StateMetaInfoSnapshot> schemas) throws Exception {
        RocksDB.loadLibrary();
        List<ColumnFamilyHandle> handles = new ArrayList<>();
        List<ColumnFamilyOptions> options = new ArrayList<>();
        List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
        try (DBOptions dbOptions = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
             WriteOptions writes = new WriteOptions().setDisableWAL(true);
             FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
            for (byte[] name : List.of(RocksDB.DEFAULT_COLUMN_FAMILY,
                    schemas.get(0).getName().getBytes(StandardCharsets.UTF_8),
                    schemas.get(1).getName().getBytes(StandardCharsets.UTF_8),
                    schemas.get(2).getName().getBytes(StandardCharsets.UTF_8))) {
                ColumnFamilyOptions family = new ColumnFamilyOptions();
                options.add(family);
                descriptors.add(new ColumnFamilyDescriptor(name, family));
            }
            RocksDB db = RocksDB.open(dbOptions, database.toString(), descriptors, handles);
            try {
                db.put(handles.get(1), writes, key("alice"), string("hello-alice"));
                db.put(handles.get(1), writes, key("bob"), string("hello-bob"));
                db.put(handles.get(2), writes, mapKey("alice", "last"), mapValue(5));
                db.put(handles.get(2), writes, mapKey("bob", "last"), mapValue(3));
                db.put(handles.get(3), writes, timer("alice", 1_700_000_000_000L), new byte[0]);
                db.put(handles.get(3), writes, timer("bob", 1_800_000_000_000L), new byte[0]);
                db.flush(flush, handles);
                try (Checkpoint snapshot = Checkpoint.create(db)) { snapshot.createCheckpoint(checkpoint.toString()); }
            } finally {
                handles.forEach(ColumnFamilyHandle::close);
                handles.clear();
                db.close();
            }
        } finally {
            handles.forEach(ColumnFamilyHandle::close);
            options.forEach(ColumnFamilyOptions::close);
        }
    }

    private static StateMetaInfoSnapshot keyed(String name, String kind, TypeSerializerSnapshot<?> value) {
        return new StateMetaInfoSnapshot(name, StateMetaInfoSnapshot.BackendStateType.KEY_VALUE,
                Map.of(KEYED_STATE_TYPE.toString(), kind), Map.of(
                NAMESPACE_SERIALIZER.toString(), VoidNamespaceSerializer.INSTANCE.snapshotConfiguration(),
                VALUE_SERIALIZER.toString(), value));
    }

    private static byte[] key(String key) throws IOException {
        SerializedCompositeKeyBuilder<String> builder = new SerializedCompositeKeyBuilder<>(StringSerializer.INSTANCE, 1, 64);
        builder.setKeyAndKeyGroup(key, group(key));
        return builder.buildCompositeKeyNamespace(VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE);
    }

    private static byte[] string(String value) throws IOException {
        DataOutputSerializer output = new DataOutputSerializer(32);
        StringSerializer.INSTANCE.serialize(value, output);
        return output.getCopyOfBuffer();
    }

    private static byte[] mapKey(String key, String mapKey) throws IOException {
        DataOutputSerializer output = new DataOutputSerializer(64);
        output.write(key(key));
        StringSerializer.INSTANCE.serialize(mapKey, output);
        return output.getCopyOfBuffer();
    }

    private static byte[] mapValue(long value) throws IOException {
        DataOutputSerializer output = new DataOutputSerializer(16);
        output.writeBoolean(false);
        LongSerializer.INSTANCE.serialize(value, output);
        return output.getCopyOfBuffer();
    }

    private static byte[] timer(String key, long timestamp) throws IOException {
        DataOutputSerializer output = new DataOutputSerializer(64);
        output.writeByte(group(key));
        TIMERS.serialize(new TimerHeapInternalTimer<>(timestamp, key, VoidNamespace.INSTANCE), output);
        return output.getCopyOfBuffer();
    }

    private static int group(String key) { return KeyGroupRangeAssignment.assignToKeyGroup(key, MAX_PARALLELISM); }
    private static FileStateHandle fileHandle(Path file) throws IOException {
        return new FileStateHandle(new org.apache.flink.core.fs.Path(file.toUri()), Files.size(file));
    }

    private static void deleteTree(Path directory) throws IOException {
        try (var files = Files.walk(directory)) {
            for (Path path : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
        }
    }
}
