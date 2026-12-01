const kafka = require('../../config/kafka');
const logger = require('../../utils/logger')
const producer = kafka.producer();

const connectProducer = async()=>{
  try {
    await producer.connect();
    logger.info("Kafka producer connected successfully!")
  } catch (error) {
    logger.error("Kafka producer connection Error: ",{
      error:error.message,
      stack:error.stack
    });
    throw error;
  }
}

const publishMessage = async(topic, msg)=>{
  try {
    await producer.send(
      {
        topic,
        messages:[
          {
            value:JSON.stringify(msg),
          }
        ]
      }
    )
    logger.info("Message published to : ", topic)
  } catch (error) {
    logger.error("Kafka producer Error: ",{
      error:error.message,
      stack:error.stack
    });
    throw error;
  }
}

const disconnectProducer = async()=>{
  await producer.disconnect();
  logger.info("Kafka producer disconnected successfully")
}

module.exports = {
  connectProducer,
  publishMessage,
  disconnectProducer
}