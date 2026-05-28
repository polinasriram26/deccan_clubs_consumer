// consumers/index.js
const {testConnection} = require('../config/mysql');
const runViewsConsumer = require("./viewsConsumer");
const likesConsumer = require("./likesConsumer");
const intrestConsumer = require("./interestConsumer");
const notificationConsumer = require("./notificationConsumer")
const PostsConsumer = require("./posts");

testConnection();
runViewsConsumer();
likesConsumer();
intrestConsumer();
notificationConsumer();
PostsConsumer();