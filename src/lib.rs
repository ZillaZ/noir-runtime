use flume::{Receiver, Sender};
use mio::event::Event;
use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::marker::PhantomData;
use std::net::{SocketAddr};
use std::ops::DerefMut;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

pub type Waker = mio::Waker;

pub enum RuntimeResponseResult<T, U> {
    Finished(T),
    PartiallyFinished(T),
    Partial,
    Err(U),
}

pub trait RuntimeResponse<T> {
    fn process(&mut self, vec: Vec<u8>) -> RuntimeResponseResult<Self, T>
    where
        Self: Sized;

    fn clear(&mut self);
}

#[derive(Debug)]
pub enum RuntimeErr<T> {
    ParseErr,
    ConnectionFailed,
    ConnectionTimedOut,
    ConnectionErr(ConnectionError),
    ChannelErr,
    Custom(T),
}

pub type OnResolve<Out, Err> = Arc<dyn for<'a> Fn(Result<Out, RuntimeErr<Err>>) + Send + Sync>;

#[derive(Clone)]
enum ConnectionState {
    SendingRequest,
    ReceivingResponse,
    Finished,
}

enum NextStep {
    Deregister,
    Reregister(Interest),
    Resolve,
    ResolveAndReregister(Interest),
    ResolveAndDeregister,
    None,
}

#[derive(Clone, Debug)]
pub enum ConnectionError {
    ResponseError(ResponseError),
    RequestError,
}

#[derive(Clone, Debug)]
enum ResponseError {
    LockingError,
    NotHTTP,
}

#[derive(Clone)]
pub struct Connection<In, Out, Error> {
    stream: Arc<Mutex<TcpStream>>,
    write_buffer: Vec<u8>,
    offset: usize,
    token: Token,
    state: ConnectionState,
    timeout: Duration,
    created_at: SystemTime,
    output: Out,
    result: Result<Out, Error>,
    _input: PhantomData<In>,
    _error: PhantomData<Error>,
}

impl<In, Out, Error> Connection<In, Out, Error>
where
    In: RuntimeWork<Out, Error> + Send,
    Out: RuntimeResponse<Error> + Default + Send,
    Error: Default
{
    fn new(
        endpoint: SocketAddr,
        token: Token,
        timeout: Duration,
    ) -> Result<Self, std::io::Error> {
        let stream = TcpStream::connect(endpoint)?;
        let stream = Arc::new(Mutex::new(stream));
        Ok(Self {
            stream,
            token,
            write_buffer: Vec::with_capacity(1024),
            offset: 0,
            state: ConnectionState::SendingRequest,
            timeout,
            created_at: SystemTime::now(),
            output: Out::default(),
            result: Err(Error::default()),
            _input: PhantomData::default(),
            _error: PhantomData::default(),
        })
    }

    fn send_request(&mut self) -> Result<NextStep, ()> {
        let Ok(mut stream) = self.stream.lock() else {
            return Err(());
        };
        Ok(match stream.write(&self.write_buffer[self.offset..]) {
            Ok(0) => {
                println!("(send_request) Connection closed.");
                NextStep::Deregister
            }
            Ok(n) => {
                self.offset += n;
                println!("(send_request) Sent {n} bytes (must send {}) | Offset is {}", self.write_buffer.len(), self.offset);
                if self.write_buffer.len() == self.offset {
                    self.state = ConnectionState::ReceivingResponse;
                    NextStep::Reregister(Interest::READABLE)
                }else{
                    NextStep::Reregister(Interest::WRITABLE)
                }
            }
            Err(e) => {
                eprintln!("(send_request) Found error: {e}");
                NextStep::Deregister
            }
        })
    }

    fn receive_response(&mut self) -> Result<NextStep, ResponseError> {
        let Ok(mut stream) = self.stream.lock() else {
            return Err(ResponseError::LockingError);
        };
        let mut buffer = vec![0; 1024];
        match stream.read(&mut buffer) {
            Ok(0) => {
                println!("(receive_response) Connection closed.");
                Ok(NextStep::ResolveAndDeregister)
            }
            Ok(n) => {
                println!("(receive_response) Got {n} bytes");
                self.offset += n;
                let result = self.output.process(buffer);
                match result {
                    RuntimeResponseResult::Finished(val) => {
                        self.output.clear();
                        self.result = Ok(val);
                        Ok(NextStep::Resolve)
                    }
                    RuntimeResponseResult::PartiallyFinished(val) => {
                        self.result = Ok(val);
                        self.output.clear();
                        Ok(NextStep::ResolveAndReregister(Interest::READABLE))
                    }
                    RuntimeResponseResult::Partial => Ok(NextStep::Reregister(Interest::READABLE)),
                    RuntimeResponseResult::Err(err) => {
                        self.result = Err(err);
                        self.output.clear();
                        Ok(NextStep::ResolveAndDeregister)
                    }
                }
            }
            Err(ref err) => {
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    Ok(NextStep::None)
                } else {
                    eprintln!("(receive_response) Found error: {err}");
                    Ok(NextStep::Deregister)
                }
            }
        }
    }

    fn handle(&mut self, event: &Event) -> Result<NextStep, ConnectionError> {
        match self.state {
            ConnectionState::SendingRequest => {
                if event.is_writable() {
                    let result = self.send_request();
                    if result.is_err() {
                        Err(ConnectionError::RequestError)
                    } else {
                        Ok(result.unwrap())
                    }
                } else {
                    Ok(NextStep::None)
                }
            }
            ConnectionState::ReceivingResponse => {
                if event.is_readable() {
                    let result = self.receive_response();
                    let Err(e) = result else {
                        return Ok(result.unwrap());
                    };
                    Err(ConnectionError::ResponseError(e))
                } else {
                    Ok(NextStep::None)
                }
            }
            ConnectionState::Finished => Ok(NextStep::Resolve),
        }
    }
}

pub struct TokenManager {
    acc: usize,
}

impl TokenManager {
    fn new() -> Self {
        Self { acc: 0 }
    }

    fn make_token(&mut self) -> Token {
        self.acc += 1;
        Token(self.acc)
    }
}

pub trait RuntimeWork<Out, Error>
where
    Out: Send,

{
    fn endpoint(&self) -> SocketAddr;
    fn on_resolve(&self) -> Option<OnResolve<Out, Error>>;
    fn bytes(&self) -> Vec<u8>;
}

pub struct NoirRuntime<Out, In, Error>
where
    Out: RuntimeResponse<Error> + Default + Send,
    In: RuntimeWork<Out, Error> + Send,
{
    poll: Poll,
    events: Events,
    work_receiver: Receiver<In>,
    response_sender: Sender<Result<Out, RuntimeErr<Error>>>,
    connections: HashMap<Token, Connection<In, Out, Error>>,
    connection_cache: HashMap<SocketAddr, Connection<In, Out, Error>>,
    token_manager: TokenManager,
    resolutions: HashMap<Token, OnResolve<Out, Error>>,
    timeout: Duration,
}

impl<Out, In, Error> NoirRuntime<Out, In, Error>
where
    Error: Clone + Default,
    Out: Clone + RuntimeResponse<Error> + Default + Send,
    In: Send + RuntimeWork<Out, Error>,
{
    pub fn new(
        work_receiver: Receiver<In>,
        response_sender: Sender<Result<Out, RuntimeErr<Error>>>,
        timeout: Duration,
    ) -> (Self, Waker) {
        let poll = Poll::new().unwrap();
        let events = Events::with_capacity(1024);
        let waker = Waker::new(poll.registry(), Token(0)).unwrap();
        (
            Self {
                poll,
                events,
                work_receiver,
                response_sender,
                timeout,
                connections: HashMap::new(),
                connection_cache: HashMap::new(),
                token_manager: TokenManager::new(),
                resolutions: HashMap::new(),
            },
            waker,
        )
    }

    pub fn work(mut self) {
        loop {
            let mut to_remove = Vec::new();
            for (token, connection) in self.connections.iter_mut() {
                let Ok(duration) = SystemTime::now().duration_since(connection.created_at) else {
                    continue;
                };
                if duration.as_millis() >= connection.timeout.as_millis() {
                    to_remove.push(*token);
                }
            }
            for token in to_remove.iter() {
                let connection = self.connections.remove(token).unwrap();
                let mut stream = connection.stream.lock().unwrap();
                self.poll.registry().deregister(stream.deref_mut()).unwrap();
                if let Some(resolve) = self.resolutions.get(token) {
                    resolve(Err(RuntimeErr::ConnectionTimedOut))
                } else {
                    self.response_sender
                        .send(Err(RuntimeErr::ConnectionTimedOut))
                        .unwrap();
                }
            }

            self.poll.poll(&mut self.events, None).unwrap();
            for event in self.events.iter() {
                match event.token() {
                    Token(0) => {
                        let Ok(request) = self.work_receiver.recv() else {
                            self.connections.remove(&Token(0));
                            self.response_sender
                                .send(Err(RuntimeErr::ChannelErr))
                                .unwrap();
                            continue;
                        };
                        let mut connection = if let Some(cached_connection) =
                            self.connection_cache.remove(&request.endpoint())
                        {
                            cached_connection
                        } else {
                            let on_resolve = request.on_resolve();
                            if let Ok(conn) = Connection::new(
                                request.endpoint(),
                                self.token_manager.make_token(),
                                self.timeout,
                            ) {
                                conn
                            } else {
                                if let Some(resolve) = on_resolve {
                                    resolve(Err(RuntimeErr::ConnectionFailed));
                                } else {
                                    self.response_sender
                                        .send(Err(RuntimeErr::ConnectionFailed))
                                        .unwrap();
                                }
                                continue;
                            }
                        };
                        connection.write_buffer = request.bytes();
                        {
                            let mut stream = connection.stream.lock().unwrap();
                            self.poll
                                .registry()
                                .register(stream.deref_mut(), connection.token, Interest::WRITABLE)
                                .unwrap();
                        }
                        if let Some(on_resolve) = request.on_resolve() {
                            self.resolutions.insert(connection.token, on_resolve);
                        }
                        self.connections.insert(connection.token, connection);
                    }
                    token => {
                        let connection = self.connections.get_mut(&token).unwrap();
                        let result = connection.handle(event);
                        if let Err(error) = result {
                            let error = RuntimeErr::ConnectionErr(error);
                            if let Some(resolve) = self.resolutions.get(&token) {
                                resolve(Err(error));
                            } else {
                                self.response_sender.send(Err(error)).unwrap();
                            }
                            continue;
                        };
                        match result.unwrap() {
                            NextStep::Deregister => {
                                let connection = self.connections.remove(&token).unwrap();
                                let mut stream = connection.stream.lock().unwrap();
                                self.poll.registry().deregister(stream.deref_mut()).unwrap();
                                self.response_sender
                                    .send(Err(RuntimeErr::ConnectionFailed))
                                    .unwrap();
                            }
                            NextStep::Reregister(interest) => {
                                let mut stream = connection.stream.lock().unwrap();
                                self.poll
                                    .registry()
                                    .reregister(stream.deref_mut(), token, interest)
                                    .unwrap();
                            }
                            NextStep::Resolve => {
                                let connection = self.connections.remove(&token).unwrap();
                                let endpoint = {
                                    let stream = connection.stream.lock().unwrap();
                                    stream.peer_addr().unwrap()
                                };
                                let result = connection.result.clone();
                                if let Some(resolve) = self.resolutions.get(&token) {
                                    if let Ok(result) = result {
                                        resolve(Ok(result));
                                    } else {
                                        resolve(Err(RuntimeErr::ParseErr));
                                    };
                                } else {
                                    if let Ok(result) = result {
                                        self.response_sender.send(Ok(result)).unwrap();
                                    } else {
                                        self.response_sender
                                            .send(Err(RuntimeErr::ParseErr))
                                            .unwrap();
                                    };
                                }
                                self.connection_cache.insert(endpoint, connection);
                            }
                            NextStep::ResolveAndDeregister => {
                                let connection = self.connections.remove(&token).unwrap();
                                let endpoint = {
                                    let stream = connection.stream.lock().unwrap();
                                    stream.peer_addr().unwrap()
                                };
                                let result = connection.result.clone();
                                if let Some(resolve) = self.resolutions.get(&token) {
                                    if let Ok(result) = result {
                                        resolve(Ok(result));
                                    } else {
                                        resolve(Err(RuntimeErr::ParseErr));
                                    };
                                } else {
                                    if let Ok(result) = result {
                                        self.response_sender.send(Ok(result)).unwrap();
                                    } else {
                                        self.response_sender
                                            .send(Err(RuntimeErr::ParseErr))
                                            .unwrap();
                                    };
                                }
                                {
                                    let mut stream = connection.stream.lock().unwrap();
                                    self.poll.registry().deregister(stream.deref_mut()).unwrap();
                                }
                                self.resolutions.remove(&connection.token);
                            }
                            NextStep::ResolveAndReregister(interest) => {
                                let connection = self.connections.remove(&token).unwrap();
                                let endpoint = {
                                    let stream = connection.stream.lock().unwrap();
                                    stream.peer_addr().unwrap()
                                };
                                let result = connection.result.clone();
                                if let Some(resolve) = self.resolutions.get(&token) {
                                    if let Ok(result) = result {
                                        resolve(Ok(result));
                                    } else {
                                        resolve(Err(RuntimeErr::ParseErr));
                                    };
                                } else {
                                    if let Ok(result) = result {
                                        self.response_sender.send(Ok(result)).unwrap();
                                    } else {
                                        self.response_sender
                                            .send(Err(RuntimeErr::ParseErr))
                                            .unwrap();
                                    };
                                }
                                {
                                    let mut stream = connection.stream.lock().unwrap();
                                    self.poll.registry().reregister(stream.deref_mut(), connection.token, interest).unwrap();
                                }
                                self.connection_cache.insert(endpoint, connection);
                            }
                            NextStep::None => (),
                        }
                    }
                }
            }
        }
    }
}
