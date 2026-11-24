const kafka = require("../../config/kafka");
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

    console.log("Kafka consumer connected successfully!");

    for (const topic of topics) {
      await consumer.subscribe({
        topic,
        fromBeginning: false, // we can make true in real production.
      });
    }

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const eventType = message.headers?.eventType?.toString();
        const data= JSON.parse(message.value?.data?.toString());

        console.log("Received kafka message:", {
          eventType,
          topic,
          partition,
          data
        });

        switch (eventType) {
          case "WELCOME_EMAIL":
            await sendWelcomeEmail(data.email, data.name)
              .then(()=>console.log("Email send successfully"))
              .catch((error)=> console.log("Email sent Failed,Error : ",error))
            break;
          case "FORGOT_PASSWORD":
            await sendForgotPasswordLink(
              data.email,
              data.name,
              data.resetURL,
            )
              .then(()=>console.log("Email send successfully"))
              .catch((error)=> console.log("Email sent Failed,Error : ",error))
            break;
            case "VERIFY_EMAIL":
              await sendVerificationEmail(
                data.email,
                data.name,
                data.verificationURL,
              )
                .then(()=>console.log("Email send successfully"))
                .catch((error)=> console.log("Email sent Failed,Error : ",error))
            break;
          default:
            throw new Error(`Unknown email type : ${type}`);
        }
        
      },
    });
  } catch (error) {
    console.log("Kafka consume Error: ", error);
    throw error;
  }
};

const disconnectConsumer = async () => consumer.disconnect();

module.exports = {
  consumer,
  connectConsumer,
  disconnectConsumer,
};
