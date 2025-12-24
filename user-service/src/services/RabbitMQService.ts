import amqp, { Channel, Connection } from "amqplib";
import config from "../config/config";
import { User } from "../database";
import { ApiError } from "../utils";

class RabbitMQService {
    private requestQueue = "USER_DETAILS_REQUEST";
    private responseQueue = "USER_DETAILS_RESPONSE";
    private connection!: any;
    private channel!: any;

    constructor() {}

    async init() {
        try { 
            // Establish connection to RabbitMQ server
            this.connection = await amqp.connect(config.msgBrokerURL!);
            this.channel = await this.connection.createChannel();

            // Asserting queues ensures they exist
            await this.channel.assertQueue(this.requestQueue);
            await this.channel.assertQueue(this.responseQueue);

            // Start listening for messages on the request queue
            this.listenForRequests();
            console.log('RabbitMQ connected successfully');
        } catch (error) {
            console.error('RabbitMQ connection failed:', error);
            throw error;
        }
    }

    private async listenForRequests() {
        this.channel.consume(this.requestQueue, async (msg: any) => {
            if (msg && msg.content) {
                try { 
                    console.log(msg);
                    const { userId } = JSON.parse(msg.content.toString());

                    const userDetails = await getUserDetails(userId);
                    console.log(`userDetails fetched are: ${userDetails}`);

                    // Send the user details response
                    this.channel.sendToQueue(
                        this.responseQueue,
                        Buffer.from(JSON.stringify(userDetails)),
                        { correlationId: msg.properties.correlationId }
                    );

                    // Acknowledge the processed message
                    this.channel.ack(msg);
                } catch (error) { 
                    console.error('Error processing message:', error);
                    this.channel.ack(msg); // Still acknowledge to prevent infinite requeue
                }
            }
        });
    }
}

const getUserDetails = async (userId: string) => {
    const userDetails = await User.findById(userId).select("-password");
    if (!userDetails) {
        throw new ApiError(404, "User not found");
    }
    return userDetails;
};

export const rabbitMQService = new RabbitMQService();