use std::{env, io};
use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread::{spawn, JoinHandle};
use crate::file_transfer::{read_config_from_file, Config, listen_for_connections};
use ctrlc;

pub mod file_transfer;

const THREAD_LIST: Vec<JoinHandle<()>> = Vec::new();

const WELCOME_BANNER: &str =
    " █████╗ ██╗   ██╗███████╗████████╗ ██████╗ ██████╗ ██████╗ ███████╗███╗   ██╗████████╗
██╔══██╗██║   ██║██╔════╝╚══██╔══╝██╔═══██╗██╔══██╗██╔══██╗██╔════╝████╗  ██║╚══██╔══╝
███████║██║   ██║███████╗   ██║   ██║   ██║██████╔╝██████╔╝█████╗  ██╔██╗ ██║   ██║
██╔══██║██║   ██║╚════██║   ██║   ██║   ██║██╔══██╗██╔══██╗██╔══╝  ██║╚██╗██║   ██║
██║  ██║╚██████╔╝███████║   ██║   ╚██████╔╝██║  ██║██║  ██║███████╗██║ ╚████║   ██║
╚═╝  ╚═╝ ╚═════╝ ╚══════╝   ╚═╝    ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝╚═╝  ╚═══╝   ╚═╝
                                                                                     ";

fn main() -> Result<(), u32> {
    let args: Vec<String> = env::args().collect();
    if let Err(e) = run(&args) {
        println!("{}", e);
    }
    Ok(())
}

fn run(args: &[String]) -> Result<(), String> {

    let configuration =
        match read_config_from_file() {
            Ok(c) => c,
            Err(e) => return Err(e)
        };

    ctrlc::set_handler(move || {
        // Send a message through the channel when Ctrl+C is pressed
        for thread in THREAD_LIST {
            thread.join().expect("Could not join thread");
        }
    })
        .expect("Error setting Ctrl-C handler");

    let config_copy = configuration.clone();
    let listener_thread =  spawn( move || {
        listen_for_connections(&config_copy).expect("Could not listen for connections");
    });

    println!("{}", WELCOME_BANNER);

    loop{
        match prompt_and_parse_command(&configuration) {
            Ok(_) => (),
            Err(e) => break
        };
    }

    listener_thread.join().expect("Could not join thread");
    for thread in THREAD_LIST {
        thread.join().expect("Could not join thread");
    }

    Ok(())
}

fn prompt_and_parse_command(config: &Config) -> Result<(), String> {
    let mut input: String = String::new();

    print!("$> ");
    io::stdout().flush().unwrap();

    io::stdin().read_line(&mut input);

    let tokens: Vec<&str> = input.trim().split_whitespace().collect();

    match tokens[0] {
        "list" => { list(tokens[1..].to_vec()) },
        "req" => { request_file(tokens[1..].to_vec(), config) },
        "exit" => {
            Err("Exiting".to_string())
        },
        _ => {
            println!("Unknown command: {}", tokens[0]);
            Ok(())
        }
    }
}

fn list(args: Vec<&str>) -> Result<(), String> {
    if args.len() < 1 {
        println!("Usage: list <files|neighbors>");
        return Ok(());
    }

    match args[0].trim() {
        "files" => {
            list_files();
        },
        "neighbors" => {
            list_neighbors();
        },
        _ => {
            println!("Usage: list <files|neighbors>");
            return Ok(());
        }
    }

    Ok(())
}

fn request_file(args: Vec<&str>, config: &Config) -> Result<(), String> {
    if args.len() < 1 {
        println!("Usage: req <filename>");
        return Ok(());
    }

    file_transfer::get_file(args[0].to_string(), args[1].to_string(), config)
}


fn list_files() {

}

fn list_neighbors() {

}


