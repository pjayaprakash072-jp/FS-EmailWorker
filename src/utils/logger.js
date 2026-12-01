const winston = require('winston');
const LokiTransport = require('winston-loki');
const path = require('path');
const fs = require('fs');

const localDirectory = path.join(process.cwd(),"logs");

if(process.env.NODE_ENV !== 'production'){
  fs.mkdirSync(localDirectory,{recursive:true});
}
// Default transport: Console.
const transports = [
  new winston.transports.Console()
]
// Local development: File transports.
if(process.env.NODE_ENV  !== 'production'){
  transports.push(
    new winston.transports.File(
      {
        filename: path.join(localDirectory,"combined.log")
      }
    ),
    new winston.transports.File(
      {
        filename: path.join(localDirectory,"error.log"),
        level:"error"
      }
    )
  )
}

// Grafana Loki transports.
if(process.env.LOKI_ENABLED === "true"){

  const requiredVariables = [
    "LOKI_URL",
    "LOKI_USER",
    "LOKI_TOKEN",
  ];

  for(const variable of requiredVariables){
    if(!process.env[variable]){
      throw new Error(`${variable} is missing in environment variables`)
    }
  }

  transports.push(
    new LokiTransport(
      {
        host: process.env.LOKI_URL,
        basicAuth:`${process.env.LOKI_USER}:${process.env.LOKI_TOKEN}`,
        labels:{
          service:"email-microservice",
          environment: process.env.NODE_ENV || "development"
        },
        json:true,
        format: winston.format.json(),
        replaceTimestamp: true,
        batching:true,
        interval:5,
        gracefulShutdown: true,
        timeout:10000,
        onConnectionError:(err)=>{
          console.error("Grafana Loki connectino error:",err.message);
        }
      }
    )
  )
}

// Create Logger.

const logger = winston.createLogger(
  {
    level:process.env.LOG_LEVEL || 'info',
    format:winston.format.combine(
      winston.format.timestamp({
        format:()=>{
          return new Date().toLocaleString("sv-SE",{
            timeZone:"Asia/Kolkata"
          }).replace(" "," India ");
        }
      }),
      winston.format.errors(
        {
          stack:true
        }
      ),
      winston.format.json()
    ),
    defaultMeta:{ 
      service: "email-microservice"
    },
    transports,
    exitOnError:false
  }
)

module.exports = logger;