const kafka = require("../../config/kafka");
const logger = require('../../utils/logger')
const {
  sendWelcomeEmail,
  sendForgotPasswordLink,
  sendVerificationEmail,
} = require("../../services/emailService");
const consumer = kafka.consumer({
  groupId: process.env.KAFKA_GROUP_ID,
});

const connectConsumer = async (topics) => {
  try {
    await consumer.connect();

    logger.info("Kafka consumer connected successfully!");

    for (const topic of topics) {
      await consumer.subscribe({
        topic,
        fromBeginning: true, // we can make true in real production.
      });

      logger.info("Kafka topic subscribed successfully",{
        topic
      })
    }

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const eventType = message.headers?.eventType?.toString();
        const payload= JSON.parse(message.value?.toString());
        const data = payload.data;
        logger.info("Received kafka message:", {
          eventType,
          topic,
          partition,
          payload
        });

        switch (eventType) {
          case "WELCOME_EMAIL":
            await sendWelcomeEmail(data.email, data.name)
              .then(()=>logger.info("Email send successfully"))
              .catch((error)=> logger.info("Email sent Failed,Error : ",error))
            break;
          case "FORGOT_PASSWORD":
            await sendForgotPasswordLink(
              data.email,
              data.name,
              data.resetURL,
            )
              .then(()=>logger.info("Email send successfully"))
              .catch((error)=> logger.error("Email sent Failed,Error : ",error))
            break;
            case "VERIFY_EMAIL":
              await sendVerificationEmail(
                data.email,
                data.name,
                data.verificationURL,
              )
                .then(()=>logger.info("Email send successfully"))
                .catch((error)=> logger.error("Email sent Failed,Error : ",error))
            break;
          default:
            throw new Error(`Unknown email type : ${eventType}`);
        }
        
      },
    });
  } catch (error) {
    logger.error("Kafka consume Error: ", {
      error:error.message,
      stack:error.stack
  });
    throw error;
  }
};

const disconnectConsumer = async () =>{
  await consumer.disconnect();
  logger.info("kafka consumer disconnected successfully")
} 

module.exports = {
  consumer,
  connectConsumer,
  disconnectConsumer,
};
