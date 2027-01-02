package io.orcher.internal;

/**
 * The JNI functions the library exports for the Java SDK, declared as the
 * Java SDK declares them (orcher-io/sdk-java,
 * sdk/src/main/java/io/orcher/internal/NativeCore.java). A change here is a
 * change to that contract.
 */
final class NativeCore {
    private NativeCore() {}

    static native int abiVersion();

    static native long runtimeNew(int workerThreads);

    static native int poll(
            long runtime, long[] ids, long[] statuses, long[] handles, byte[][] data, long timeoutMillis);

    static native void cancel(long runtime, long id);
    static native int logNext(long runtime, long id);
    static native int logLevel(int level);
    static native int apiKeyNext(long runtime, long id);
    static native int apiKeyAnswer(byte[] answer);

    static native int hostStart(long runtime, long id, byte[] options);

    static native int hostShutdown(long host, long id);

    static native int hostNextActivation(long host, long id);

    static native int hostNextTask(long host, long id);

    static native int hostNextActorOperation(long host, long id);

    static native int hostCompleteActivation(long host, long id, byte[] result);

    static native int hostCompleteTask(long host, long id, byte[] outcome);

    static native int hostCompleteActorOperation(long host, long id, byte[] result);

    static native int hostTaskCancelled(long host, long id, byte[] token);

    static native int hostAppendStream(long host, long id, byte[] append);

    static native int hostGetState(long host, long id, byte[] call);

    static native int hostSetState(long host, long id, byte[] call);

    static native int hostDeleteState(long host, long id, byte[] call);

    static native int hostListStateKeys(long host, long id, byte[] call);

    static native int clientCall(long client, long id, byte[] call);

    static native long hostHeartbeat(long host, byte[] heartbeat, byte[][] answer);

    static native long hostCheckpointActivation(long host, byte[] progress, byte[][] answer);

    static native long hostReleaseRun(long host, byte[] runId, byte[][] answer);

    static native long hostReportPressure(long host, byte[] pressure, byte[][] answer);

    static native long hostWireMetrics(long host, byte[][] answer);

    static native long clientConnect(long runtime, byte[] options, long[] client, byte[][] answer);

    static native void hostFree(long host);

    static native void clientFree(long client);

    static native long replayCarriesWholeJournal(byte[] recorded, byte[][] answer);

    static native long replayResolve(byte[] recorded, byte[] namespace, byte[][] answer);

    static native long replayCheck(byte[] recorded, byte[] result, byte[][] answer);
}
