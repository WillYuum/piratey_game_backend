use actix::prelude::*;
use actix_web::{guard, web, App, Error, HttpRequest, HttpResponse, HttpServer};
use actix_web_actors::ws;
use serde::{Deserialize, Serialize};

#[derive(Message)]
#[rtype(result = "()")]
pub struct TestMessage {
    pub message: String,
}

impl Handler<TestMessage> for WsActor {
    type Result = ();

    fn handle(&mut self, msg: TestMessage, ctx: &mut Self::Context) {
        // Print received test message
        println!("Received test message: {}", msg.message);

        // Reply with an acknowledgment message
        ctx.text(format!("Server received: {}", msg.message));
    }
}

#[derive(Debug, Serialize, Deserialize)]
enum ClientMessage {
    PlayerInput {
        player_id: usize,
        input: PlayerInput,
    },
}

#[derive(Debug, Serialize, Deserialize)]
struct PlayerInput {}

#[derive(Debug, Serialize, Deserialize)]
struct WsActor {}

impl Actor for WsActor {
    type Context = ws::WebsocketContext<Self>;
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for WsActor {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Ping(msg)) => ctx.pong(&msg),
            Ok(ws::Message::Text(text)) => {
                println!("Received message: {}", text);
                ctx.text(text);
            }
            Ok(ws::Message::Binary(bin)) => {
                println!("Received binary data: {:?}", bin);
                ctx.binary(bin);
            }
            Ok(ws::Message::Close(reason)) => {
                println!("WebSocket connection closed. Reason: {:?}", reason);
                ctx.close(reason);
                ctx.stop();
            }
            _ => (),
        }
    }
}

// async fn websocket_handler(
//     req: HttpRequest,
//     stream: web::Payload,
// ) -> Result<HttpResponse, actix_web::Error> {
//     println!("WebSocket handshake request headers: {:?}", req.headers());
//     let res = ws::start(WsActor {}, &req, stream);
//     println!("WebSocket connection established");
//     res
// }

async fn websocket_route(req: HttpRequest, stream: web::Payload) -> Result<HttpResponse, Error> {
    let resp = ws::start(WsActor {}, &req, stream);
    resp
}

async fn index(req: HttpRequest, stream: web::Payload) -> Result<HttpResponse, Error> {
    let resp = ws::start(WsActor {}, &req, stream);
    println!("{:?}", resp);
    resp
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    println!("Hello, world!");

    HttpServer::new(|| {
        App::new().route("/", web::get().to(index))
        // .service(web::resource("/").guard(guard::Get()).to(websocket_route))
    })
    .bind(("localhost", 8080))
    .unwrap_or_else(move |err| {
        panic!("Error: {}", err);
    })
    .run()
    .await
}
