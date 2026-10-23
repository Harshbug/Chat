import mongoose from 'mongoose'
const {Schema}=mongoose;

export const User=mongoose.model('User',new Schema({
    username:{
        type:String,
        unique:true,
        required:true,
    },
    passwordHash:{
        type:String,
        required:true,
    }
}))

export const Conversation = mongoose.model('Conversation', new Schema({
    members:[{
        type:Schema.Types.ObjectId,
        ref:'User',//referencing User model
        index:true,//suitable for chat application though there;s cost extra memory
    }]
}))
//one doc per conversation used to hand our sequence number atomically
// atomic updates and concurrency
export const Counter=mongoose.model('Counter',new Schema({
    _id:String,//conversation id as string
    seq:{type:Number,default:0},
}));

const messageSchema=new Schema({
    conversationId:{
        type:Schema.Types.ObjectId,
        required:true,
    },
    seq:{
        type:Number,
        required:true,
    },
    senderId:{
        type:Schema.Types.ObjectId,
        required:true,
    },
    clientMsgId:{
        type:String,
        required:true,
    },
    body:{
        type:String,
        required:true,
        maxlength:4000
    },
},{timestamps:{createdAt:true,updatedAt:false}})
    
messageSchema.index({ conversationId: 1, seq: 1 }, { unique: true });
messageSchema.index({conversationId:1,clientMsgId:1},{unique:true});

export const Message=mongoose.model('Message',messageSchema);

