use crate::{
    operations::all_operations::{Pull, Push},
    zmq_socket::ZmqSocket,
};
use std::collections::VecDeque;

#[derive(Debug)]
pub struct ZmqPushSocket {
    message_queue: VecDeque<Vec<u8>>,
    clients: Vec<ZmqSocket<Push>>,
    next_client_id: usize,
}

#[derive(Debug)]
pub struct ZmqPullSocket {
    client: ZmqSocket<Pull>,
}
