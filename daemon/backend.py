#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
daemon.backend
~~~~~~~~~~~~~~~~~

This module provides a backend object to manage and persist backend daemon.
It implements a basic backend server using streaprous_raw_connection for raw socket handling.
It supports handling multiple client connections concurrently and routing requests using a
custom HTTP adapter.

Requirements:
--------------
- streaprous_raw_connection: provides raw socket networking interface.
- threading: Enables concurrent client handling via threads.
- response: response utilities.
- httpadapter: the class for handling HTTP requests.
- CaseInsensitiveDict: provides dictionary for managing headers or routes.


Notes:
------
- The server create daemon threads for client handling.
- The current implementation error handling is minimal, socket errors are printed to the console.
- The actual request processing is delegated to the HttpAdapter class.

Usage Example:
--------------
>>> create_backend("127.0.0.1", 9000, routes={})

"""

import socket
import threading
import argparse

import asyncio
import inspect

from .response import *
from .httpadapter import HttpAdapter
from .dictionary import CaseInsensitiveDict

# Import streaprous raw connection
from streaprous_socket.streaprous_raw_connection import (
    create_raw_socket,
    accept,
    run_conn_recv,
    run_conn_send,
    close_connection,
    clean_expired_connections,
    connections,
    DEFAULT_INTERFACE_NAME
)
# from streaprous_socket.streaprous_raw_connection import clean_expired_connections, connections

import selectors
sel = selectors.DefaultSelector()

mode_async = "callback"
#mode_async = "coroutine"
mode_async = "threading"

# luu danh sach thread va state ket noi cua client
client_threads = []
client_states = {}


def handle_client(ip, port, conn, addr, routes):
    """
    Initializes an HttpAdapter instance and delegates the client handling logic to it.

    :param ip (str): IP address of the server.
    :param port (int): Port number the server is listening on.
    :param conn (socket.socket): Client connection socket.
    :param addr (tuple): client address (IP, port).
    :param routes (dict): Dictionary of route handlers.
    """
    print("[Backend] Invoke handle_client accepted connection from {}".format(addr))
    # print("str: {}".format(ip))
    # print("lengthSring {}". format(len(ip)))
    # print("int {}".format(port))
    # print("[socket] {}".format(conn))
    # print("tuple {}".format(addr))
    # print("dict {}".format(routes))
    
    if conn is None:
        # print("[Backend] Debug: conn is None in handle_client for {}".format(addr))
        client_states[addr] = "DISCONNECTED"
        return
    else:
        client_states[addr] = "CONNECTED"
        # print("[Backend] Debug: client {} state is CONNECTED".format(addr))

    daemon = HttpAdapter(ip, port, conn, addr, routes)

    # Handle client
    daemon.handle_client(conn, addr, routes)

    client_states[addr] = "CLOSED"

    # print("[Backend] Debug: finished handle_client for {}".format(addr))


# Callback for handling new client (itself run in sync mode)
def handle_client_callback(server, ip, port,conn, addr, routes):
    """
    Initialize connection instance and delegates the client handling logic to it.

    :param ip (str): IP address of the server.
    :param port (int): Port number the server is listening on.
    :param routes (dict): Dictionary of route handlers.
    """
    print("[Backend] Invoke handle_client_callback accepted connection from {}".format(addr))
    if conn is None:
        # print("[Backend] Debug: callback conn is None for {}".format(addr))
        client_states[addr] = "DISCONNECTED"
        return
    else:
        client_states[addr] = "CONNECTED"

    daemon = HttpAdapter(ip, port, conn, addr, routes)

    # Handle client
    daemon.handle_client(conn, addr, routes)

    client_states[addr] = "CLOSED"

    # print("[Backend] Debug: finished handle_client_callback for {}".format(addr))


# Handle client using streaprous raw connection
def handle_client_raw(server, conn_info, routes):
    """
    Handle client connection using streaprous raw connection.
    
    :param server: Raw socket
    :param conn_info: conn_struct tuple for the established connection
    :param routes (dict): Dictionary of route handlers.
    """
    print("[Backend] Invoke handle_client_raw for {}:{}".format(conn_info.client_ip, conn_info.client_port))
    if server is None or conn_info is None:
        # print("[Backend] Debug: server or conn_info is None in handle_client_raw")
        return

    # check trang thai handshake truoc khi xu ly raw connection
    client_key = (conn_info.client_ip, conn_info.client_port)
    if conn_info.state == "ESTABLISHED":
        client_states[client_key] = "ESTABLISHED"
        # print("[Backend] Debug: raw client {} state = ESTABLISHED".format(client_key))

    else:
        # print("[Backend] Debug: raw client {} not ESTABLISHED, closing".format(client_key))
        client_states[client_key] = "DISCONNECTED"
        close_connection(server, conn_info)
        return
    
    # Create HttpAdapter with connection info
    daemon = HttpAdapter(
        conn_info.server_ip,
        conn_info.server_port,
        None,  # conn not used with raw sockets
        (conn_info.client_ip, conn_info.client_port),
        routes
    )
    
    # Store connection info for use in HttpAdapter
    daemon.conn_info = conn_info
    daemon.raw_socket = server
    
    # Handle client using raw connection
    daemon.handle_client_raw(server, conn_info, routes)

    # neu client ngat ket noi dot ngot lam handle_client_raw return -> close

    if client_key in connections:
        # print("[Backend] Debug: cleanup leftover raw connection for {}".format(client_key))
        close_connection(server, conn_info)
        client_states[client_key] = "DISCONNECTED"
    else:
        client_states[client_key] = "CLOSED"
        # print("[Backend] Debug: raw connection {} closed normal".format(client_key))


# Coroutine async/await for handling new client
async def handle_client_coroutine(reader, writer):
    """
    Coroutine in async communication to initialize connection instance
    then delegates the client handling logic to it.

    :param reader (StreamReader): Stream reader wrapper.
    :param write (Stream write): Stream write wrapper.
    """
    addr = writer.get_extra_info("peername")
    print("[Backend] Invoke handle_client_coroutine accepted connection from {}".format(addr))

    # Handle client in asynchronous mode
    while True:
        if reader is None or writer is None:
            break
        if reader.at_eof():
            # print("[Backend] Debug: coroutine client {} disconnected".format(addr))
            client_states[addr] = "DISCONNECTED"
            writer.close()
            break
        else:
            client_states[addr] = "CONNECTED"

        daemon = HttpAdapter(None, None, None, None, None)
        await daemon.handle_client_coroutine(reader, writer)

async def async_server(ip="0.0.0.0", port=7000, routes={}):
    print("[Backend] async_server **ASYNC** listening on port {}".format(port))
    if routes != {}:
        print("[Backend] route settings")
        for key, value in routes.items():
            isCoFunc = ""
            if inspect.iscoroutinefunction(value):
               isCoFunc += "**ASYNC** "
            print("   + ('{}', '{}'): {}{}".format(key[0], key[1], isCoFunc, str(value)))

    async_server = await asyncio.start_server(handle_client_coroutine, ip, port)
    async with async_server:
        await async_server.serve_forever()
    return


def run_backend(ip, port, routes, interface=None):
    """
    Starts the backend server, binds to the specified IP and port, and listens for incoming
    connections using streaprous_raw_connection for external IPs or standard sockets for localhost.
    Each connection is handled in a separate thread.

    :param ip (str): IP address to bind the server.
    :param port (int): Port number to listen on.
    :param routes (dict): Dictionary of route handlers.
    :param interface (str, optional): Network interface to bind to. Defaults to platform default.
    """
    # This global variable to configure the asynchrnous mode or not
    global mode_async

    print("[Backend] run_backend with routes={}".format(routes))
    # Process async stream for registering the service and terminate
    if mode_async == "coroutine":

       asyncio.run(async_server(ip, port, routes))
       return

    # Check if IP is localhost/loopback
    is_localhost = (ip == "127.0.0.1" or ip == "::1" or ip.startswith("127.") or ip == "localhost")
    
    if is_localhost:
        # raise ValueError("Invalid localhost address")
        # ?
        # print("[Backend] Debug: localhost detected, switch to run_backend_standard")
        run_backend_standard(ip, port, routes)
        return

    # Auto-detect interface if not provided
    if interface is None:
        from start_backend import detect_interface
        interface = detect_interface(ip)

    # Process socket object using streaprous_raw_connection
    try:
        # Create raw socket
        server = create_raw_socket()
        
        print("[Backend] Listening on port {}".format(port))
        if routes != {}:
            print("[Backend] route settings")
            for key, value in routes.items():
               isCoFunc = ""
               if inspect.iscoroutinefunction(value):
                  isCoFunc += "**ASYNC** "
               print("   + ('{}', '{}'): {}{}".format(key[0], key[1], isCoFunc, str(value)))

        # chay thread ngam don cac connection raw bi timeout
        cleaner_thread = threading.Thread(
            target=clean_expired_connections,
            daemon=True
        )
        cleaner_thread.start()
        # print("[Backend] Debug: started clean_expired_connections background thread")

        # Main accept loop using streaprous raw connection
        while True:
            # Accept connection using raw socket handshake
            conn_info = accept(server, ip, port, interface)
            
            if conn_info is None:
                continue
                
            print("[Backend] Accepted connection from {}:{}".format(conn_info.client_ip, conn_info.client_port))
            
            # Handle client in a separate thread
            client_thread = threading.Thread(
                target=handle_client_raw,
                args=(server, conn_info, routes),
                daemon=True
            )
            client_thread.start()

            client_key = (conn_info.client_ip, conn_info.client_port)
            client_states[client_key] = "CONNECTED"

            # loc lai list thread dang active
            alive_threads = []
            for t in client_threads:
                if t.is_alive():
                    alive_threads.append(t)
                else:
                    # print("[Backend] Debug: raw thread {} finished".format(t.name))
                    pass
            client_threads.clear()
            for t in alive_threads:
                client_threads.append(t)
            client_threads.append(client_thread)
            # print("[Backend] Debug: active raw client threads = {}".format(len(client_threads)))

    except socket.error as e:
      print("Socket error: {}".format(e))
    except PermissionError:
      print("Permission error: Raw sockets require root privileges (sudo)")
    except Exception as e:
      print("Error: {}".format(e))


def run_backend_standard(ip, port, routes):
    """
    Starts the backend server using standard sockets for localhost connections.
    
    :param ip (str): IP address to bind the server.
    :param port (int): Port number to listen on.
    :param routes (dict): Dictionary of route handlers.
    """
    global mode_async
    
    print("[Backend] run_backend_standard with routes={}".format(routes))
    
    # Process async stream for registering the service and terminate
    if mode_async == "coroutine":
        asyncio.run(async_server(ip, port, routes))
        return

    # Process socket object using standard socket
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        server.bind((ip, port))
        server.listen(50)

        print("[Backend] Listening on port {}".format(port))
        if routes != {}:
            print("[Backend] route settings")
            for key, value in routes.items():
               isCoFunc = ""
               if inspect.iscoroutinefunction(value):
                  isCoFunc += "**ASYNC** "
               print("   + ('{}', '{}'): {}{}".format(key[0], key[1], isCoFunc, str(value)))

        if mode_async == "callback":
            sel.register(server, selectors.EVENT_READ, (handle_client_callback, ip, port, routes))

        while True:
            # Accept connection
            conn, addr = server.accept()
            print("[Backend] Accepted connection from {}:{}".format(addr[0], addr[1]))
            if conn is None:
                # print("[Backend] Debug: accept returned None conn")
                continue
            else:
                client_states[addr] = "CONNECTED"

            if mode_async == "callback":
                # print("[Backend] Debug: run callback mode for {}".format(addr))
                handle_client_callback(server, ip, port, conn, addr, routes)
                continue
            
            # Handle client in a separate thread
            client_thread = threading.Thread(
                target=handle_client,
                args=(ip, port, conn, addr, routes),
                daemon=True
            )
            client_thread.start()

            alive_threads = []
            for t in client_threads:
                if t.is_alive():
                    alive_threads.append(t)
                else:
                    # print("[Backend] Debug: standard thread {} finished".format(t.name))
                    pass
            client_threads.clear()
            for t in alive_threads:
                client_threads.append(t)
            client_threads.append(client_thread)
            # print("[Backend] Debug: active standard client threads = {}".format(len(client_threads)))

    except socket.error as e:
      print("Socket error: {}".format(e))
    except Exception as e:
      print("Error: {}".format(e))

def create_backend(ip, port, routes={}, interface=None):
    """
    Entry point for creating and running the backend server.

    :param ip (str): IP address to bind the server.
    :param port (int): Port number to listen on.
    :param routes (dict, optional): Dictionary of route handlers. Defaults to empty dict.
    :param interface (str, optional): Network interface to bind to. Defaults to platform default.
    """
    
    run_backend(ip, port, routes, interface)
