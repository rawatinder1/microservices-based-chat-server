import amqp, { Channel } from "amqplib";
import config from "../config/config";
import { FCMService } from "./FCMService"



class RabbitMQService {
    private channel!: Channel;
    private fcmService = new FCMService();
   

    constructor() {
        this.init();
    }

    async init() {
        const connection = await amqp.connect(config.msgBrokerURL!);
        this.channel = await connection.createChannel();
        await this.consumeNotification();
    }

    async consumeNotification() {
        await this.channel.assertQueue(config.queue.notifications);
        this.channel.consume(config.queue.notifications, async (msg) => {
            if (msg && msg.content) {
                try{
                    const {
                    type,
                    userId,
                    message,
                    userEmail,
                    userToken,
                    fromName,
                    } = JSON.parse(msg.content.toString());

                     if (type === "MESSAGE_RECEIVED") { 
                        //send a push notification
                        await this.fcmService.sendPushNotification(
                            userToken,
                            message
                        );
                   
                    }
                     this.channel.ack(msg); // Acknowledge the message after processing

                }catch(error){
                    console.log("ERROR PROCESSING MESSAGE",error );
                    this.channel.ack(msg);// still acknowledge.
                }

            }
                
                
            })
    };
}


export const rabbitMQService = new RabbitMQService();