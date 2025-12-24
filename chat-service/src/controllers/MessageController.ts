import { Request, Response } from "express";
import { AuthRequest } from "../middleware";
import { Message } from "../database";
import { ApiError, handleMessageReceived } from "../utils";
import { UserStatusStore } from "../utils/userStatusStore"; // Import this

const userStatusStore = UserStatusStore.getInstance(); // Add this

const send = async (req: AuthRequest, res: Response) => {
    try {
        const { receiverId, message } = req.body;
        const { _id, email, name } = req.user;

        validateReceiver(_id, receiverId);

        // Check if receiver is online before deciding on notification
        const isReceiverOnline = userStatusStore.isUserOnline(receiverId);
        
        const newMessage = await Message.create({
            senderId: _id,
            receiverId,
            message,
            // Set status based on receiver's online status
            status: isReceiverOnline ? "Delivered" : "NotDelivered"
        });

        // ONLY send notification if receiver is offline
        if (!isReceiverOnline) {
            await handleMessageReceived(name, email, receiverId, message);
            console.log(`Offline notification sent for receiver ${receiverId}`);
        } else {
            console.log(`Receiver ${receiverId} is online, notification skipped`);
        }

        return res.json({
            status: 200,
            message: "Message sent successfully!",
            data: newMessage,
            notificationSent: !isReceiverOnline
        });
    } catch (error: any) {
        return res.json({
            status: 500,
            message: error.message,
        });
    }
};

const validateReceiver = (senderId: string, receiverId: string) => {
    if (!receiverId) {
        throw new ApiError(404, "Receiver ID is required.");
    }

    if (senderId == receiverId) {
        throw new ApiError(400, "Sender and receiver cannot be the same.");
    }
};

const getConversation = async (req: AuthRequest, res: Response) => {
    try {
        const { receiverId } = req.params;
        const senderId = req.user._id;

        // Get all messages in the conversation
        const messages = await Message.find({
            $or: [
                { senderId, receiverId },
                { senderId: receiverId, receiverId: senderId },
            ],
        }).sort({ createdAt: 1 }); // Sort by creation time

        // Mark all messages sent TO the current user (from the other person) as "Seen"
        // Only update messages that aren't already seen
        const messagesToMarkAsSeen = messages.filter(msg => 
            msg.receiverId.toString() === senderId.toString() && 
            msg.status !== "Seen"
        );

        if (messagesToMarkAsSeen.length > 0) {
            console.log(`Marking ${messagesToMarkAsSeen.length} messages as seen for user ${senderId}`);
            
            // Update messages to "Seen" status
            await Message.updateMany(
                {
                    _id: { $in: messagesToMarkAsSeen.map(msg => msg._id) },
                    receiverId: senderId,
                    status: { $ne: "Seen" }
                },
                { status: "Seen" }
            );

            // Update the messages array to reflect the new status
            messagesToMarkAsSeen.forEach(msg => {
                msg.status = "Seen" as any;
            });

            console.log(`Successfully marked ${messagesToMarkAsSeen.length} messages as seen`);
        }

        return res.json({
            status: 200,
            message: "Messages retrieved successfully!",
            data: messages,
            messagesMarkedAsSeen: messagesToMarkAsSeen.length
        });
    } catch (error: any) {
        return res.json({
            status: 500,
            message: error.message,
        });
    }
};

export {
    send,
    getConversation,
};