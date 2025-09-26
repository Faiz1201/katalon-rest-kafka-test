package kafka

import static com.kms.katalon.core.checkpoint.CheckpointFactory.findCheckpoint
import static com.kms.katalon.core.testcase.TestCaseFactory.findTestCase
import static com.kms.katalon.core.testdata.TestDataFactory.findTestData
import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject
import static com.kms.katalon.core.testobject.ObjectRepository.findWindowsObject

import com.kms.katalon.core.annotation.Keyword
import com.kms.katalon.core.checkpoint.Checkpoint
import com.kms.katalon.core.cucumber.keyword.CucumberBuiltinKeywords as CucumberKW
import com.kms.katalon.core.mobile.keyword.MobileBuiltInKeywords as Mobile
import com.kms.katalon.core.model.FailureHandling
import com.kms.katalon.core.testcase.TestCase
import com.kms.katalon.core.testdata.TestData
import com.kms.katalon.core.testobject.TestObject
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import com.kms.katalon.core.webui.keyword.WebUiBuiltInKeywords as WebUI
import com.kms.katalon.core.windows.keyword.WindowsBuiltinKeywords as Windows

import com.kms.katalon.core.util.KeywordUtil
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.ConsumerRecord

import java.time.Duration
import internal.GlobalVariable

class KafkaKeywords {

	@Keyword
	def sendMessage(String bootstrap, String topic, String key, String value) {
		Properties props = new Properties()
		props.put('bootstrap.servers', bootstrap)
		props.put('key.serializer', 'org.apache.kafka.common.serialization.StringSerializer')
		props.put('value.serializer', 'org.apache.kafka.common.serialization.StringSerializer')
		props.put('acks', 'all')

		KafkaProducer<String,String> producer = new KafkaProducer<>(props)
		try {
			producer.send(new ProducerRecord<>(topic, key, value)).get()
			KeywordUtil.logInfo("Kafka sent → topic=${topic}, key=${key}, value=${value}")
		} finally {
			producer.close()
		}
	}

	@Keyword
	String consumeOne(String bootstrap, String topic, String groupId, int timeoutSec = 10) {
		Properties props = new Properties()
		props.put('bootstrap.servers', bootstrap)
		props.put('group.id', groupId)
		props.put('key.deserializer', 'org.apache.kafka.common.serialization.StringDeserializer')
		props.put('value.deserializer', 'org.apache.kafka.common.serialization.StringDeserializer')
		props.put('auto.offset.reset', 'earliest')
		props.put('enable.auto.commit', 'true')

		KafkaConsumer<String,String> consumer = new KafkaConsumer<>(props)
		consumer.subscribe(java.util.Arrays.asList(topic))

		long end = System.currentTimeMillis() + timeoutSec*1000
		try {
			while (System.currentTimeMillis() < end) {
				ConsumerRecords<String,String> records = consumer.poll(Duration.ofMillis(500))
				for (ConsumerRecord<String,String> r : records) {
					KeywordUtil.logInfo("Kafka received ← ${r.value()}")
					return r.value()
				}
			}
			throw new AssertionError("No message from ${topic} within ${timeoutSec}s")
		} finally {
			consumer.close()
		}
	}
}
