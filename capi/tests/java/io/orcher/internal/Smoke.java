package io.orcher.internal;

import java.nio.charset.StandardCharsets;

/**
 * Loads the library into a JVM and calls every function the Java SDK
 * declares, without an engine: each one links, takes and gives bytes as the
 * Java SDK expects, and refuses a missing handle rather than crashing.
 * Run with -Djava.library.path pointing at the library.
 */
public final class Smoke {
    private static final byte[] GARBAGE = {(byte) 0xff, (byte) 0xff};

    private static void check(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    public static void main(String[] args) {
        System.loadLibrary("orcher_core");
        check(NativeCore.abiVersion() == 1, "ABI version 1");
        long runtime = NativeCore.runtimeNew(1);
        check(runtime != 0, "a runtime");

        // Logs: the level is set and read back, and a pull waits until
        // cancelled.
        check(NativeCore.logLevel(3) == 4, "warn until set");
        check(NativeCore.logLevel(4) == 3, "the level set");
        check(NativeCore.logLevel(9) == -1, "no such level");
        check(NativeCore.logNext(0, 1) == -1, "no runtime, no pull");
        check(NativeCore.logNext(runtime, 99) == 0, "the log pull queued");
        NativeCore.cancel(runtime, 99);
        long[] ids = new long[4];
        long[] statuses = new long[4];
        long[] handles = new long[4];
        byte[][] data = new byte[4][];
        int n = 0;
        for (int i = 0; i < 100 && n == 0; i++) {
            n = NativeCore.poll(runtime, ids, statuses, handles, data, 100);
        }
        check(n == 1 && ids[0] == 99 && statuses[0] == 2, "the log pull cancelled");

        // Tokens: a pull waits until cancelled; an answer nobody waits for
        // is dropped, and bytes that are no answer are refused.
        check(NativeCore.apiKeyNext(0, 1) == -1, "no runtime, no token pull");
        check(NativeCore.apiKeyNext(runtime, 98) == 0, "the token pull queued");
        NativeCore.cancel(runtime, 98);
        n = 0;
        for (int i = 0; i < 100 && n == 0; i++) {
            n = NativeCore.poll(runtime, ids, statuses, handles, data, 100);
        }
        check(n == 1 && ids[0] == 98 && statuses[0] == 2, "the token pull cancelled");
        check(NativeCore.apiKeyAnswer(null) == 0, "an empty answer is dropped");
        check(NativeCore.apiKeyAnswer(GARBAGE) == -1, "garbage is no answer");

        // Nothing finished: nothing written.
        data[0] = new byte[] {1};
        check(NativeCore.poll(runtime, ids, statuses, handles, data, 20) == 0, "an empty poll");
        check(data[0].length == 1, "an empty poll left the arrays alone");

        // A host that cannot start answers through poll, with its error.
        check(NativeCore.hostStart(runtime, 7, GARBAGE) == 0, "the start queued");
        n = 0;
        for (int i = 0; i < 100 && n == 0; i++) {
            n = NativeCore.poll(runtime, ids, statuses, handles, data, 100);
        }
        check(n == 1, "one finished request");
        check(ids[0] == 7, "its id");
        check(statuses[0] == -1, "an error");
        check(handles[0] == 0, "no host");
        check(data[0] != null && data[0].length > 0, "the error's bytes");

        // A client connects lazily; a call it cannot decode is answered.
        byte[] url = "http://127.0.0.1:1".getBytes(StandardCharsets.UTF_8);
        byte[] options = new byte[url.length + 2];
        options[0] = 0x0a;
        options[1] = (byte) url.length;
        System.arraycopy(url, 0, options, 2, url.length);
        long[] client = new long[1];
        byte[][] answer = new byte[1][];
        check(NativeCore.clientConnect(runtime, options, client, answer) == 0, "a client");
        check(client[0] != 0 && answer[0] == null, "its handle, no error");
        check(NativeCore.clientCall(client[0], 8, GARBAGE) == 0, "the call queued");
        n = 0;
        for (int i = 0; i < 100 && n == 0; i++) {
            n = NativeCore.poll(runtime, ids, statuses, handles, data, 100);
        }
        check(n == 1 && ids[0] == 8 && statuses[0] == 0, "the call answered");
        check(data[0] != null && data[0].length > 0, "its answer's bytes");
        NativeCore.clientFree(client[0]);

        check(NativeCore.clientConnect(runtime, GARBAGE, client, answer) == -1, "bad options refused");
        check(client[0] == 0 && answer[0] != null && answer[0].length > 0, "with an error");

        // Without a host or client, every call is refused, and none crashes.
        check(NativeCore.hostShutdown(0, 1) == -1, "hostShutdown");
        check(NativeCore.hostNextActivation(0, 1) == -1, "hostNextActivation");
        check(NativeCore.hostNextTask(0, 1) == -1, "hostNextTask");
        check(NativeCore.hostNextActorOperation(0, 1) == -1, "hostNextActorOperation");
        check(NativeCore.hostCompleteActivation(0, 1, null) == -1, "hostCompleteActivation");
        check(NativeCore.hostCompleteTask(0, 1, GARBAGE) == -1, "hostCompleteTask");
        check(NativeCore.hostCompleteActorOperation(0, 1, null) == -1, "hostCompleteActorOperation");
        check(NativeCore.hostTaskCancelled(0, 1, GARBAGE) == -1, "hostTaskCancelled");
        check(NativeCore.hostAppendStream(0, 1, null) == -1, "hostAppendStream");
        check(NativeCore.hostGetState(0, 1, null) == -1, "hostGetState");
        check(NativeCore.hostSetState(0, 1, null) == -1, "hostSetState");
        check(NativeCore.hostDeleteState(0, 1, null) == -1, "hostDeleteState");
        check(NativeCore.hostListStateKeys(0, 1, null) == -1, "hostListStateKeys");
        check(NativeCore.clientCall(0, 1, null) == -1, "clientCall");
        answer[0] = null;
        check(NativeCore.hostHeartbeat(0, GARBAGE, answer) == -1, "hostHeartbeat");
        check(NativeCore.hostCheckpointActivation(0, null, answer) == -1, "hostCheckpointActivation");
        check(NativeCore.hostReleaseRun(0, null, answer) == -1, "hostReleaseRun");
        check(NativeCore.hostReportPressure(0, null, new byte[0][]) == -1, "hostReportPressure");
        answer[0] = null;
        check(NativeCore.hostWireMetrics(0, answer) == -1, "hostWireMetrics");
        check(answer[0] != null && answer[0].length > 0, "with an error");
        // The replay calls need no runtime. An empty recorded activation has
        // no journal entries to skip, so it carries its whole journal.
        answer[0] = null;
        check(NativeCore.replayCarriesWholeJournal(new byte[0], answer) == 0, "replayCarriesWholeJournal");
        check(answer[0] != null && answer[0].length == 1 && answer[0][0] == 1, "its one byte");
        check(NativeCore.replayCarriesWholeJournal(GARBAGE, answer) == -1, "a bad recording refused");
        check(answer[0] != null && answer[0].length > 0, "with an error");
        byte[] ns = "default".getBytes(StandardCharsets.UTF_8);
        check(NativeCore.replayResolve(GARBAGE, ns, answer) == -1, "replayResolve");
        check(NativeCore.replayCheck(GARBAGE, null, answer) == -1, "replayCheck");
        check(answer[0] != null && answer[0].length > 0, "with an error");
        NativeCore.cancel(runtime, 12345);
        NativeCore.hostFree(0);
        NativeCore.clientFree(0);

        System.out.println("NativeCore: every function linked and answered");
    }
}
