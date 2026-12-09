package com.jmqtt.core.cluster.seria;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.esotericsoftware.kryo.serializers.CompatibleFieldSerializer;
import com.esotericsoftware.kryo.util.Pool;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.StreamSerializer;
import com.jmqtt.core.cluster.ClusterMessage;
import com.jmqtt.core.cluster.record.ClusterMessageRecord;
import com.jmqtt.core.cluster.record.RetainMessageRecord;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Set;

@Slf4j
public class KryoSerializer implements StreamSerializer<Object> {

    private static final byte KRYO_ROUTE = 1;
    private static final byte JAVA_ROUTE = 0;

    private static final Set<String> KRYO_PACKAGES = Set.of(
            "com.jmqtt.core.cluster",
            "com.jmqtt.core.mqtt.store",
            "com.jmqtt.core.mqtt.model",
            "com.jmqtt.core.auth",
            "com.jmqtt.core.config"
    );

    private final Pool<Kryo> kryoPool;

    public KryoSerializer() {
        this.kryoPool = new Pool<>(true, false, 50) {
            @Override
            protected Kryo create() {
                Kryo kryo = new Kryo();
                kryo.setRegistrationRequired(false);
                kryo.setDefaultSerializer(CompatibleFieldSerializer.class);
                kryo.register(ClusterMessage.class);
                kryo.register(ClusterMessageRecord.class);
                kryo.register(RetainMessageRecord.class);
                return kryo;
            }
        };
    }

    @Override
    public void write(ObjectDataOutput out, Object obj) throws IOException {
        if (shouldUseKryo(obj)) {
            writeWithKryo(out, obj);
        } else {
            out.writeByte(JAVA_ROUTE);
            writeWithJava(out, obj);
        }
    }

    @Override
    public Object read(ObjectDataInput in) throws IOException {
        byte route = in.readByte();
        if (route == KRYO_ROUTE) {
            return readWithKryo(in);
        }
        return readWithJava(in);
    }

    private boolean shouldUseKryo(Object obj) {
        if (obj == null) return false;
        String pkg = obj.getClass().getPackageName();
        return KRYO_PACKAGES.stream().anyMatch(pkg::startsWith);
    }

    private void writeWithKryo(ObjectDataOutput out, Object obj) throws IOException {
        Kryo kryoInstance = kryoPool.obtain();
        try (ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
             Output output = new Output(outputStream)) {
            kryoInstance.writeClassAndObject(output, obj);
            output.flush();
            out.writeByte(KRYO_ROUTE);
            out.writeByteArray(outputStream.toByteArray());
        } catch (Exception e) {
            log.error("Kryo serialization failed", e);
            throw new RuntimeException("Kryo serialization failed", e);
        } finally {
            kryoPool.free(kryoInstance);
        }
    }

    private Object readWithKryo(ObjectDataInput in) throws IOException {
        Kryo kryoInstance = kryoPool.obtain();
        byte[] bytes = in.readByteArray();
        if (bytes == null || bytes.length == 0) {
            kryoPool.free(kryoInstance);
            return null;
        }
        try (Input input = new Input(bytes)) {
            return kryoInstance.readClassAndObject(input);
        } catch (Exception e) {
            log.error("Kryo deserialization failed", e);
            throw new RuntimeException("Kryo deserialization failed", e);
        } finally {
            kryoPool.free(kryoInstance);
        }
    }

    private void writeWithJava(ObjectDataOutput out, Object obj) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(obj);
            out.writeByteArray(baos.toByteArray());
        }
    }

    private Object readWithJava(ObjectDataInput in) throws IOException {
        byte[] bytes = in.readByteArray();
        if (bytes == null) return null;
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return ois.readObject();
        } catch (ClassNotFoundException e) {
            throw new IOException(e);
        }
    }

    @Override
    public int getTypeId() {
        return 999;
    }

}
