require('dotenv').config();

const express = require('express');
const app = express();

app.use(express.json());

const {
  createTopics
}= require('./src/worker/kafka/createTopics')
const {
  connectConsumer,
  disconnectConsumer
}= require('./src/worker/kafka/consumer')
const {
  connectProducer,
  disconnectProducer
}= require('./src/worker/kafka/producer')
const logger = require('./src/utils/logger')

const {CONSUMER_TOPICS} = require('./src/worker/kafka/topics')

const PORT = process.env.PORT || 5007;
let server;
let isShuttingDown = false;

process.on("uncaughtException",(err)=>{
  logger.error("Uncaught Exception",{
    error:err.message,
    stack: err.stack
  });

  process.exit(1);
})

process.on("unhandledRejection",(reason)=>{
  logger.error("Unhandled Promise Rejection",{
    error:reason instanceof Error ? reason.message: String(reason),
    stack:reason instanceof Error ? reason.stack: undefined
  });

  process.exit(1);
})
const startServer = async()=>{
  try {
    logger.info("Starting Email Microservices....");
    await createTopics();
    await connectConsumer(Object.values(CONSUMER_TOPICS));
    await connectProducer();
    server = app.listen(PORT,()=>{
      logger.info("Server is running at port: ",{
        port:PORT,
        environment: process.env.NODE_ENV
      });
    })
  } catch (error) {
    logger.error(' Server start Error : ',{
      error:error.message,
      stack:error.stack
    });
    process.exit(1);
  }
}

const shutdown = async (signal)=>{
  if(isShuttingDown) return;
  isShuttingDown = true;
  logger.info("Shutdown signal received,",{
    signal
  });

  try {
    if(server){
      await new Promise((resolve,reject)=>{
        server.close((error)=>{
          if(error) reject(error);
          else resolve();
        })
      })
    }
    await disconnectProducer();
    await disconnectConsumer();

    logger.info("Email Microservice stopped successfully");

  } catch (error) {
    logger.error("Error during application shutdown",{
      error:error.message,
      stack:error.stack
    });

    process.exitCode = 1;
  }finally{
    await new Promise((resolve)=>{
      logger.once("finish",resolve);
      logger.end();
    })
  }
}

process.on("SIGINT",()=>shutdown("SIGINT"));
process.on("SIGTERM",()=>shutdown("SIGTERM"))
startServer();