import { Server } from "http";
import { Socket, Server as SocketIOServer } from "socket.io";
import app from "./app";
import { Message, connectDB } from "./database/index";
import config from "./config/config";
import { UserStatusStore } from "./utils/userStatusStore";
import { handleMessageReceived } from "./utils";
const { rabbitMQService } = require("./services/RabbitMQService");

let server: Server;
const userStatusStore = UserStatusStore.getInstance();
const socketUserMap = new Map<string, string>(); // socketId -> userId

const startServer = async () => {
    try {
        // Connect to database
        await connectDB();
        console.log("Database connected");

        // Initialize RabbitMQ
        await rabbitMQService.init();
        console.log("RabbitMQ client initialized and listening for messages.");

        // Start server
        server = app.listen(config.PORT, () => {
            console.log(`Server is running on port ${config.PORT}`);
        });

        // Initialize Socket.IO
        const io = new SocketIOServer(server, {
            cors: {
                origin: "*",
                methods: ["GET", "POST"]
            }
        });

        // Connection error handling
        io.engine.on("connection_error", (err) => {
            console.log("Connection error:", err.req);
            console.log("Error details:", err.code, err.message, err.context);
        });
        
        io.on("connection", (socket: Socket) => {
            console.log("Client connected");

            // User comes online
            socket.on("userOnline", async (userId: string) => {
                try {
                    if (!userId) {
                        console.error("No userId provided");
                        return;
                    }
                    
                    // Join room
                    socket.join(userId);
                    
                    // VERIFY the join worked
                    const rooms = Array.from(socket.rooms);
                    console.log(`Socket ${socket.id} joined rooms:`, rooms);
                    console.log(`Room "${userId}" now has ${io.sockets.adapter.rooms.get(userId)?.size || 0} sockets`);
                    
                    socketUserMap.set(socket.id, userId);
                    userStatusStore.setUserOnline(userId);
                    
                    // Check for any undelivered messages and mark them as delivered
                    try {
                        const undeliveredMessages = await Message.find({
                            receiverId: userId,
                            status: "NotDelivered"
                        }).sort({ createdAt: 1 }); // Oldest first
                        
                        if (undeliveredMessages.length > 0) {
                            console.log(`Found ${undeliveredMessages.length} undelivered messages for user ${userId}`);
                            
                            // Update all undelivered messages to delivered
                            await Message.updateMany(
                                { receiverId: userId, status: "NotDelivered" },
                                { status: "Delivered" }
                            );
                            
                            // Send all undelivered messages to the user
                            undeliveredMessages.forEach(msg => {
                                socket.emit("receiveMessage", {
                                    _id: msg._id,
                                    senderId: msg.senderId,
                                    receiverId: msg.receiverId,
                                    message: msg.message,
                                    status: "Delivered", // Updated status
                                    timestamp: msg.createdAt
                                });
                            });
                            
                            
                            
                            console.log(`Delivered ${undeliveredMessages.length} queued messages to user ${userId}`);
                        }
                    } catch (messageError) {
                        console.error("Error processing undelivered messages:", messageError);
                        // Don't fail the connection if message processing fails
                    }
                    
                    // Send confirmation back to client
                    socket.emit("userOnlineSuccess", {
                        userId,
                        socketId: socket.id,
                        rooms: rooms,
                        undeliveredMessagesProcessed: true
                    });
                    
                } catch (error) {
                    console.error("Error in userOnline:", error);
                }
            });

            socket.on("sendMessage", async (data) => {
                try {
                    let parsedData = data;
                    if (typeof data === 'string') {
                        parsedData = JSON.parse(data);
                    }
                    
                    const { senderId, receiverId, message, senderName, senderEmail } = parsedData;
                    
                    console.log("\n📨 SENDING MESSAGE:");
                    console.log(`  From: ${senderId}`);
                    console.log(`  To: ${receiverId}`);
                    console.log(`  Message: ${message}`);
                    
                    if (!senderId || !receiverId || !message) {
                        socket.emit("error", "Missing required fields");
                        return;
                    }
                    
                    // CHECK IF RECEIVER'S ROOM EXISTS AND USER STATUS
                    const receiverRoom = io.sockets.adapter.rooms.get(receiverId);
                    const isReceiverOnline = userStatusStore.isUserOnline(receiverId);
                    const isReceiverConnected = !!receiverRoom;
                    
                    console.log(`  Receiver room "${receiverId}" exists: ${isReceiverConnected ? 'YES ✅' : 'NO ❌'}`);
                    console.log(`  Receiver online status: ${isReceiverOnline ? 'ONLINE ✅' : 'OFFLINE ❌'}`);
                    
                    if (receiverRoom) {
                        console.log(`  Sockets in receiver's room: ${receiverRoom.size}`);
                        console.log(`  Socket IDs in room:`, Array.from(receiverRoom));
                    }
                    
                    // Determine if message can be delivered immediately
                    const canDeliver = isReceiverConnected && isReceiverOnline;
                    const initialStatus = canDeliver ? "Delivered" : "NotDelivered";
                    
                    // Save message with appropriate initial status
                    const msg = await Message.create({
                        senderId,
                        receiverId,
                        message,
                        status: initialStatus
                    });
                    console.log(`  Message saved to DB with ID: ${msg._id} and status: ${initialStatus}`);
                    
                    // EMIT TO RECEIVER'S ROOM if online and connected
                    if (canDeliver) {
                        console.log(`  Emitting to room "${receiverId}"...`);
                        io.to(receiverId).emit("receiveMessage", {
                            _id: msg._id,
                            senderId,
                            receiverId,
                            message,
                            status: msg.status,
                            timestamp: msg.createdAt
                        });
                        console.log(`  Message emitted to room "${receiverId}"`);
                    } else {
                        // Handle offline message using RabbitMQ notification
                        console.log(`  Receiver is offline, triggering notification...`);
                        
                        try {
                            await handleMessageReceived(
                                senderName || `User ${senderId}`, // Fallback if senderName not provided
                                senderEmail || '', // Fallback if senderEmail not provided
                                receiverId,
                                message
                            );
                            console.log(`  Offline notification sent via RabbitMQ for receiver ${receiverId}`);
                        } catch (notificationError) {
                            console.error(`  Failed to send offline notification:`, notificationError);
                            // Don't fail the message sending if notification fails
                        }
                    }
                    
                    // Send confirmation to sender
                    socket.emit("messageSent", { 
                        success: true, 
                        messageId: msg._id,
                        status: msg.status,
                        receiverWasOnline: isReceiverOnline,
                        receiverWasConnected: isReceiverConnected,
                        notificationSent: !canDeliver
                    });
                    
                } catch (error) {
                    console.error("Error in sendMessage:", error);
                    socket.emit("error", "Failed to send message");
                }
            });

            // Handle message delivery acknowledgment
            socket.on("messageDelivered", async (data) => {
                try {
                    const { messageId, receiverId } = data;
                    
                    // Verify the user is authorized to mark this message as delivered
                    const userId = socketUserMap.get(socket.id);
                    if (userId !== receiverId) {
                        socket.emit("error", "Unauthorized to mark message as delivered");
                        return;
                    }
                    
                    // Update message status to delivered
                    const updatedMessage = await Message.findByIdAndUpdate(
                        messageId,
                        { status: "Delivered" },
                        { new: true }
                    );
                    
                    if (updatedMessage) {
                        console.log(`Message ${messageId} marked as delivered`);
                        
                        // Notify sender about delivery
                        io.to(updatedMessage.senderId).emit("messageStatusUpdate", {
                            messageId,
                            status: "Delivered",
                            timestamp: new Date()
                        });
                    }
                    
                } catch (error) {
                    console.error("Error in messageDelivered:", error);
                    socket.emit("error", "Failed to update message delivery status");
                }
            });



            // User disconnects
            socket.on("disconnect", () => {
                const userId = socketUserMap.get(socket.id);
                if (userId) {
                    userStatusStore.setUserOffline(userId);
                    socketUserMap.delete(socket.id);
                    console.log(`User ${userId} went offline`);
                }
                console.log("Client disconnected");
            });
        });

    } catch (error) {
        console.error("Server startup error:", error);
        process.exit(1);
    }
};

const exitHandler = () => {
    if (server) {
        server.close(() => {
            console.log("Server closed");
            process.exit(0);
        });
    } else {
        process.exit(0);
    }
};

process.on("uncaughtException", (error) => {
    console.error("Uncaught Exception:", error);
    exitHandler();
});

process.on("unhandledRejection", (error) => {
    console.error("Unhandled Rejection:", error);
    exitHandler();
});

process.on("SIGTERM", exitHandler);
process.on("SIGINT", exitHandler);

// Start the server
startServer();