/*
 * This file is part of spark.
 *
 *  Copyright (c) lucko (Luck) <luck@lucko.me>
 *  Copyright (c) contributors
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package me.lucko.spark.common.sampler;

import me.lucko.spark.common.sampler.java.MergeStrategy;
import me.lucko.spark.common.sampler.source.ClassSourceLookup;
import me.lucko.spark.proto.SparkSamplerProtos;
import me.lucko.spark.test.TestClass2;
import me.lucko.spark.test.plugin.TestCommandSender;
import me.lucko.spark.test.plugin.TestSparkPlugin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class SamplerTest {

    @ParameterizedTest
    @EnumSource
    public void testSampler(SamplerType samplerType, @TempDir Path directory) throws ExecutionException, InterruptedException, TimeoutException {
        if (samplerType == SamplerType.ASYNC) {
            String os = System.getProperty("os.name").toLowerCase(Locale.ROOT).replace(" ", "");
            assumeTrue(os.equals("linux") || os.equals("macosx"), "async profiler is only supported on Linux and macOS");
        }

        Thread thread = new Thread(new TestClass2(), "Test Thread");
        thread.start();

        try (TestSparkPlugin plugin = new TestSparkPlugin(directory)) {
            Sampler sampler = new SamplerBuilder()
                    .threadDumper(new ThreadDumper.Specific(thread))
                    .threadGrouper(ThreadGrouper.BY_POOL)
                    .samplingInterval(5)
                    .forceJavaSampler(samplerType == SamplerType.JAVA)
                    .completeAfter(5, TimeUnit.SECONDS)
                    .start(plugin.platform());

            String libraryVersion = sampler.getLibraryVersion();
            if (samplerType == SamplerType.ASYNC) {
                assertNotNull(libraryVersion);
                System.out.println("Using async profiler version: " + libraryVersion);
            } else {
                assertNull(libraryVersion);
            }

            assertInstanceOf(samplerType.implClass(), sampler);
            assertEquals(samplerType, sampler.getType());

            assertNotEquals(-1, sampler.getAutoEndTime());
            sampler.getFuture().get(30, TimeUnit.SECONDS);

            Sampler.ExportProps exportProps = new Sampler.ExportProps()
                    .creator(TestCommandSender.INSTANCE.toData())
                    .classSourceLookup(() -> ClassSourceLookup.create(plugin.platform()));

            if (samplerType == SamplerType.JAVA) {
                exportProps.mergeStrategy(MergeStrategy.SAME_METHOD);
            }

            SparkSamplerProtos.SamplerData proto = sampler.toProto(plugin.platform(), exportProps);
            assertNotNull(proto);

            List<SparkSamplerProtos.ThreadNode> threads = proto.getThreadsList();
            assertEquals(1, threads.size());

            SparkSamplerProtos.ThreadNode protoThread = threads.get(0);
            assertEquals("Test Thread", protoThread.getName());
            assertTrue(protoThread.getChildrenList().stream().anyMatch(n -> n.getClassName().equals("me.lucko.spark.test.TestClass2") && n.getMethodName().equals("test")));
            assertTrue(protoThread.getChildrenList().stream().anyMatch(n -> n.getClassName().equals("me.lucko.spark.test.TestClass2") && n.getMethodName().equals("testA")));
            assertTrue(protoThread.getChildrenList().stream().anyMatch(n -> n.getClassName().equals("me.lucko.spark.test.TestClass2") && n.getMethodName().equals("testB")));

            Map<String, String> classSourcesMap = proto.getClassSourcesMap();
            assertEquals(1, classSourcesMap.size());
            assertEquals("test2", classSourcesMap.get("me.lucko.spark.test.TestClass2"));

            Map<String, String> methodSourcesMap = proto.getMethodSourcesMap();
            if (samplerType == SamplerType.ASYNC) {
                assertEquals(2, methodSourcesMap.size());
                assertEquals("test2_A", methodSourcesMap.get("me.lucko.spark.test.TestClass2;testA;()V"));
                assertEquals("test2_B", methodSourcesMap.get("me.lucko.spark.test.TestClass2;testB;()V"));
            } else {
                assertEquals(0, methodSourcesMap.size());
            }

            Map<String, String> lineSourcesMap = proto.getLineSourcesMap();
            if (samplerType == SamplerType.JAVA) {
                assertEquals(2, lineSourcesMap.size());
                assertEquals("test2_A", lineSourcesMap.get("me.lucko.spark.test.TestClass2;45"));
                assertEquals("test2_B", lineSourcesMap.get("me.lucko.spark.test.TestClass2;49"));
            } else {
                assertEquals(0, lineSourcesMap.size());
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    public void testCancelBeforeTimeout(SamplerType samplerType, @TempDir Path directory) throws Exception {
        if (samplerType == SamplerType.ASYNC) {
            String os = System.getProperty("os.name").toLowerCase(Locale.ROOT).replace(" ", "");
            assumeTrue(os.equals("linux") || os.equals("macosx"), "async profiler is only supported on Linux and macOS");
        }

        try (TestSparkPlugin plugin = new TestSparkPlugin(directory)) {
            Sampler sampler = new SamplerBuilder()
                    .threadDumper(ThreadDumper.ALL)
                    .threadGrouper(ThreadGrouper.BY_POOL)
                    .samplingInterval(5)
                    .forceJavaSampler(samplerType == SamplerType.JAVA)
                    .completeAfter(2, TimeUnit.SECONDS)
                    .start(plugin.platform());

            assertEquals(samplerType, sampler.getType());

            sampler.stop(true);
            assertThrows(TimeoutException.class, () -> sampler.getFuture().get(4, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testCancelJavaSamplerMidThreadDump(@TempDir Path directory) throws Exception {
        CountDownLatch dumping = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> samplerThread = new AtomicReference<>();

        ThreadDumper blockingDumper = new ThreadDumper() {
            @Override
            public ThreadInfo[] dumpThreads(ThreadMXBean threadBean) {
                samplerThread.set(Thread.currentThread());
                dumping.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return new ThreadInfo[0];
            }

            @Override
            public boolean isThreadIncluded(long threadId, String threadName) {
                return true;
            }

            @Override
            public SparkSamplerProtos.SamplerMetadata.ThreadDumper getMetadata() {
                return ThreadDumper.ALL.getMetadata();
            }
        };

        try (TestSparkPlugin plugin = new TestSparkPlugin(directory)) {
            Sampler sampler = new SamplerBuilder()
                    .threadDumper(blockingDumper)
                    .threadGrouper(ThreadGrouper.BY_POOL)
                    .samplingInterval(5)
                    .forceJavaSampler(true)
                    .completeAfter(20, TimeUnit.SECONDS)
                    .start(plugin.platform());

            assertTrue(dumping.await(10, TimeUnit.SECONDS));
            sampler.stop(true);
            release.countDown();

            samplerThread.get().join(10_000);
            assertFalse(samplerThread.get().isAlive());
            assertFalse(sampler.getFuture().isCompletedExceptionally());
        }
    }

}
