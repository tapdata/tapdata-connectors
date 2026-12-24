package io.tapdata.mongodb.reader;

import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapdata.exception.TapCodeException;
import io.tapdata.mongodb.error.MongodbErrorCode;
import io.tapdata.common.concurrent.SimpleConcurrentProcessorImpl;
import io.tapdata.common.concurrent.TapExecutors;
import io.tapdata.mongodb.entity.MongodbConfig;
import io.tapdata.mongodb.entity.MongoCdcOffset;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.core.api.impl.JsonParserImpl;
import io.tapdata.pdk.core.api.impl.serialize.ObjectSerializableImplV2;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.junit.jupiter.api.*;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.*;

/**
 * @author samuel
 * @Description
 * @create 2024-05-08 17:53
 **/
@DisplayName("Class MongodbV4StreamReader Test")
class MongodbV4StreamReaderTest {
    @Nested
    class ResumeTokenTest {
        private final BsonDocument token = new BsonDocument("_data", new BsonString("8266AABBCC"));
        @SuppressWarnings("unchecked")
        private final ChangeStreamIterable<RawBsonDocument> stream = mock(ChangeStreamIterable.class, RETURNS_SELF);

        private Object roundTrip(Object offset) {
            ObjectSerializableImplV2 serializer = new ObjectSerializableImplV2();
            ReflectionTestUtils.setField(serializer, "jsonParser", new JsonParserImpl());
            Object checkpoint = new MongoCdcOffset(null, offset).toOffset();
            return MongoCdcOffset.fromOffset(serializer.toObject(serializer.fromObject(checkpoint))).getCdcOffset();
        }

        private void readFrom(Object offset) throws Exception {
            MongoDatabase database = mock(MongoDatabase.class);
            when(database.withReadConcern(ReadConcern.MAJORITY)).thenReturn(database);
            when(database.watch(anyList(), eq(RawBsonDocument.class))).thenReturn(stream);
            MongodbV4StreamReader reader = new MongodbV4StreamReader();
            ReflectionTestUtils.setField(reader, "mongoDatabase", database);
            ReflectionTestUtils.setField(reader, "mongodbConfig", new MongodbConfig());
            ReflectionTestUtils.setField(reader, "running", new AtomicBoolean(true));
            // Stop after applying the resume options, before opening a cursor.
            StreamReadConsumer consumer = mock(StreamReadConsumer.class);
            IllegalStateException stop = new IllegalStateException("Stop before opening cursor");
            doThrow(stop).when(consumer).streamReadStarted();
            try {
                reader.read(mock(TapConnectorContext.class), Collections.singletonList("test"), offset, 10, consumer);
            } catch (IllegalStateException ex) {
                Assertions.assertSame(stop, ex);
            }
        }

        @Test
        void savesPlainBsonAcrossPdkRoundTrip() {
            RawBsonDocument raw = new RawBsonDocument(token, new BsonDocumentCodec());
            Object saved = new MongodbV4StreamReader.OffsetEvent(null, raw).getOffset();
            Assertions.assertEquals(BsonDocument.class, saved.getClass());
            Assertions.assertEquals(token, roundTrip(saved));
            Assertions.assertSame(token, new MongodbV4StreamReader.OffsetEvent(null, token).getOffset());
        }

        @Test
        void resumesLegacyRawCheckpoint() throws Exception {
            Object legacy = roundTrip(new RawBsonDocument(token, new BsonDocumentCodec()));
            Assertions.assertTrue(legacy instanceof LinkedHashMap);
            readFrom(legacy);
            verify(stream).startAfter(token);
            verify(stream, never()).startAtOperationTime(any());
        }

        @Test
        void preservesBsonFieldsAndOrderWithStringData() throws Exception {
            token.append("_typeBits", new BsonBinary(new byte[]{1, 2, 3}));
            Map<String, Object> legacy = new LinkedHashMap<>(token);
            legacy.put("_data", token.getString("_data").getValue());
            readFrom(legacy);
            verify(stream).startAfter(argThat(actual -> token.equals(actual)
                    && Arrays.equals(actual.keySet().toArray(), token.keySet().toArray())));
        }

        @Test
        void rejectsUnrecoverableTokensWithoutLeakingValues() {
            Map<String, Object> lossy = new LinkedHashMap<>(token);
            lossy.put("_typeBits", "sensitive-value");
            for (Object bad : Arrays.asList(Collections.emptyMap(), Collections.singletonMap("_data", ""),
                    Collections.singletonMap("_data", 17), lossy, "sensitive-value")) {
                IllegalArgumentException ex = Assertions.assertThrows(IllegalArgumentException.class, () -> readFrom(bad));
                assertFalse(ex.getMessage().contains("sensitive-value"));
            }
            verify(stream, never()).startAfter(any());
        }

        @Test
        void passesExistingBsonDocumentThrough() throws Exception {
            readFrom(token);
            verify(stream).startAfter(same(token));
        }

        @Test
        void keepsIntegerOperationTime() throws Exception {
            readFrom(123);
            verify(stream).startAtOperationTime(new BsonTimestamp(123, 0));
            verify(stream, never()).startAfter(any());
        }
    }

	@Test
	void testOnDestroy() {
		MongoClient mongoClient = mock(MongoClient.class);
		AtomicBoolean running = new AtomicBoolean(true);
		MongodbV4StreamReader mongodbV4StreamReader = new MongodbV4StreamReader();
		ReflectionTestUtils.setField(mongodbV4StreamReader, "mongoClient", mongoClient);
		ReflectionTestUtils.setField(mongodbV4StreamReader, "running", running);

		mongodbV4StreamReader.onDestroy();

		assertFalse(((AtomicBoolean) ReflectionTestUtils.getField(mongodbV4StreamReader, "running")).get());
		verify(mongoClient, times(1)).close();
		assertNull(ReflectionTestUtils.getField(mongodbV4StreamReader, "mongoClient"));

		ReflectionTestUtils.setField(mongodbV4StreamReader, "mongoClient", null);
		running.set(true);
		ReflectionTestUtils.setField(mongodbV4StreamReader, "running", running);

		mongodbV4StreamReader.onDestroy();

		assertFalse(((AtomicBoolean) ReflectionTestUtils.getField(mongodbV4StreamReader, "running")).get());
	}

	@Test
	void testOnStartUsesDecodeConfig() {
		MongodbConfig mongodbConfig = mock(MongodbConfig.class);
		when(mongodbConfig.getUri()).thenReturn("mongodb://localhost:27017/test");
		when(mongodbConfig.getDecodeThreads()).thenReturn(2);
		when(mongodbConfig.getDecodeQueueSize()).thenReturn(4);
		MongoClient mongoClient = mock(MongoClient.class);
		MongodbV4StreamReader mongodbV4StreamReader = new MongodbV4StreamReader();
		ReflectionTestUtils.setField(mongodbV4StreamReader, "mongoClient", mongoClient);
		@SuppressWarnings("unchecked")
		SimpleConcurrentProcessorImpl<?, ?> processor = mock(SimpleConcurrentProcessorImpl.class);

		try (MockedStatic<TapExecutors> tapExecutors = mockStatic(TapExecutors.class)) {
			tapExecutors.when(() -> TapExecutors.createSimple(2, 4, "MongodbV4StreamReader-Processor")).thenReturn(processor);
			mongodbV4StreamReader.onStart(mongodbConfig);
			tapExecutors.verify(() -> TapExecutors.createSimple(2, 4, "MongodbV4StreamReader-Processor"));
		}
	}

	@Test
	void testOnStartUsesDefaultDecodeConfig() {
		MongodbConfig mongodbConfig = new MongodbConfig();
		mongodbConfig.setUri("mongodb://localhost:27017/test");
		MongoClient mongoClient = mock(MongoClient.class);
		MongodbV4StreamReader mongodbV4StreamReader = new MongodbV4StreamReader();
		ReflectionTestUtils.setField(mongodbV4StreamReader, "mongoClient", mongoClient);
		@SuppressWarnings("unchecked")
		SimpleConcurrentProcessorImpl<?, ?> processor = mock(SimpleConcurrentProcessorImpl.class);

		try (MockedStatic<TapExecutors> tapExecutors = mockStatic(TapExecutors.class)) {
			tapExecutors.when(() -> TapExecutors.createSimple(8, 32, "MongodbV4StreamReader-Processor")).thenReturn(processor);
			mongodbV4StreamReader.onStart(mongodbConfig);
			tapExecutors.verify(() -> TapExecutors.createSimple(8, 32, "MongodbV4StreamReader-Processor"));
		}
	}

    @Nested
	class OpenChangeStreamPreAndPostImagesTest{
		MongoDatabase mongoDatabase;
		MongodbV4StreamReader mongodbV4StreamReader;
		@BeforeEach
		void setUp(){
			mongoDatabase = mock(MongoDatabase.class);
			mongodbV4StreamReader = new MongodbV4StreamReader();
			ReflectionTestUtils.setField(mongodbV4StreamReader, "mongoDatabase", mongoDatabase);
			ReflectionTestUtils.setField(mongodbV4StreamReader,"isPreImage",true);
		}
		@Test
		void testOpenedSuccessfully(){
			when(mongoDatabase.runCommand(any())).thenReturn(new Document());
			mongodbV4StreamReader.openChangeStreamPreAndPostImages(Arrays.asList("test"));
			verify(mongoDatabase,times(0)).createCollection("test");
		}

		@Test
		void testTableNotExist(){
			MongoException mongoException = new MongoException(26,"Collection test does not exist");
			when(mongoDatabase.runCommand(any())).thenThrow(mongoException).thenReturn(new Document());
			mongodbV4StreamReader.openChangeStreamPreAndPostImages(Arrays.asList("test"));
			verify(mongoDatabase,times(1)).createCollection("test");
			verify(mongoDatabase,times(2)).runCommand(any());
		}

		@Test
		void testError(){
			MongoException mongoException = new MongoException(27,"error");
			when(mongoDatabase.runCommand(any())).thenThrow(mongoException);
			Assertions.assertThrows(MongoException.class,()->mongodbV4StreamReader.openChangeStreamPreAndPostImages(Arrays.asList("test")));
		}
	}
}