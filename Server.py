import socket
from concurrent.futures import ThreadPoolExecutor
import sys
import threading
import os
from datetime import datetime, timezone
import mimetypes
from urllib.parse import unquote


'''
Workflow: 
1. a main function that continuously listen to socket connection
    a. How do I parse http headers? 
    b. How to handle file access request
2. upon receiving a connection, it handles it in a separate thead
    a. how to use thread pool?
    b. What status code to respond?
    c. How to write multithread log?
    d. 304 Not modified?
'''

# globals
IP = '127.0.0.1'
PORT = 8008
BUFSIZE = 4096
MAX_CONN = 50
KEEPALIVETTL = 10.0

path = os.path.realpath(sys.argv[0]).split('\\')
path=path[:-1]
filepath = path[0]
for dir in path[1:]:
    filepath = os.path.join(filepath+'\\',dir)

CWD = filepath
print(CWD)
LOG_FILE = "server.log"
ASSETS_DIR = os.path.abspath(os.path.join(CWD, "assets"))
log_lock = threading.Lock()



def Mainloop():
    # create a main socket
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((IP, PORT))

    # listen to a queue of 5 req
    server_socket.listen(5)
    server_socket.settimeout(1.0)
    print(f"Server is listening on {IP}:{PORT}...")

    # start mainloop
    with ThreadPoolExecutor(max_workers=MAX_CONN) as executor:
        while True:
            try:
                # get new connection and corresponding address
                conn, address = server_socket.accept()
                print(f"New connection from {address}")

                # Throw it into thread pool
                executor.submit(Handleconnection, conn, address)
            
            except socket.timeout:
                continue
            except KeyboardInterrupt:
                print("\nServer is shuting down")
                break
            except Exception as e:
                print(f"\nAccept error: {e}")

    server_socket.close()


def Handleconnection(conn:socket.socket, address:tuple):
    # set keep alive timeout
    conn.settimeout(KEEPALIVETTL)
    
    try:
        # for keep alive
        while True:
            # get user input
            usr_in = conn.recv(BUFSIZE)

            # handling possible bad requests
            if not usr_in:
                # write_log(address[0], "None", 400, "No request")
                return
            
            request = parse_request(usr_in)

            # check request validity
            if not request or request["method"] not in ["GET", "HEAD"]:
                conn.sendall(error_response(400))
                write_log(address[0], "Unknown", 400, "Bad request")
                return
            # check file trasversal, highly unlike to trigger, because browers automatically deletes file trasvaersal attempts such as /../../, only using self constructed request or /.../.../ can trigger this exception.
            if not is_safe_path(request['path']):
                conn.sendall(error_response(403))
                write_log(address[0], request['path'], 403, "Forbidden")
                return

            # check if file exists
            path = os.path.join(CWD, request["path"].strip('/'))
            alive = "keep-alive" if request['headers'].get('connection') == 'keep-alive' else "close"

            # print(request)
            # Check if requested file exists

            # If requested nothing or the assets folder
            if request["path"] == "/":
                request["path"] = "/assets"
                path = os.path.join(CWD, "assets")

            # Check if the requested item is a dir
            if os.path.isdir(path):
                conn.sendall(createHTML(path, request["path"], alive=='keep-alive'))
                write_log(address[0], request["path"], 200, "Directory listed")
            
            # If request item simply doesn't exists
            elif not os.path.isfile(path):
                conn.sendall(error_response(404))
                write_log(address[0], path, 404, "Does not exist")
                return
            
            # If request exsts
            else:
                try:
                    # get the last modified time of item
                    file_mtime_ts = os.path.getmtime(path)
                    file_mtime = datetime.fromtimestamp(file_mtime_ts, timezone.utc)
                    file_mtime = file_mtime.replace(microsecond=0)
                    # Format
                    time = "%a, %d %b %Y %H:%M:%S GMT"
                    lastmodi = file_mtime.strftime(time)
                    # check if request contains if-modified-since field
                    if_modified = request['headers'].get('if-modified-since')
                    sent_file = True

                    # Check the last time file is modified compared to client modified time.
                    if if_modified:
                        try:
                            client_time = datetime.strptime(if_modified, time)
                            client_time = client_time.replace(tzinfo=timezone.utc)
                            # Set sent file to false if file didn't change since last sent
                            if file_mtime <= client_time:
                                sent_file = False
                        
                        except ValueError:
                            pass

                    # If file did not change since last time
                    if not sent_file:
                        headers = (
                                "HTTP/1.1 304 Not Modified\r\n"
                                f"Connection: {'keep-alive' if alive=='keep-alive' else 'close'}\r\n\r\n"
                                    )
                        conn.sendall(headers.encode('utf-8'))
                        write_log(address[0], request["path"], 304, "Cached")

                    # If file indeed change
                    else: 
                        # Read file
                        with open(path, 'rb') as f:
                            file_data = f.read()
                        
                        # use mimetypes to determine the type of file
                        content_type, _ = mimetypes.guess_type(path)
                        if content_type is None:
                            # conver to a simple byte stream if not determinable
                            content_type = 'application/octet-stream'
                        
                        # Construct header
                        headers = (
                            "HTTP/1.1 200 OK\r\n"
                            f"Content-Type: {content_type}\r\n"
                            f"Content-Length: {len(file_data)}\r\n"
                            f"Last-Modified: {lastmodi}\r\n"
                            f"Connection: {alive}\r\n\r\n"
                        )
                        
                        if request["method"] == "GET":
                            conn.sendall(headers.encode('utf-8') + file_data)
                        elif request["method"] == "HEAD":
                            conn.sendall(headers.encode('utf-8'))
                            
                        write_log(address[0], request["path"], 200, "File served")
                    
                except Exception as e:
                    conn.sendall(error_response(403)) 
                    write_log(address[0], request["path"], 403, f"Read Error: {e}")

            # if connection = close
            if alive != 'keep-alive':
                break
    
    # Keep alive timeout
    except socket.timeout:
        print(f"Connection {address} timed out.")
    except Exception as e:
        print(f"Error handling {address}: {e}")
    finally:
        # Close connection regardlessly.
        conn.close()

# parse the input of user
def parse_request(raw_data: bytes):
    try:
        request_str = raw_data.decode('utf-8')
    except UnicodeDecodeError:
        # Return none for so that it can be treated as bad request
        return None 

    # Splite head and body
    parts = request_str.split('\r\n\r\n', 1) 
    header_part = parts[0]
    body_part = parts[1] if len(parts) > 1 else ""

    # Splite request head
    lines = header_part.split('\r\n')
    # return None if incorrect format
    if not lines:
        return None

    # Splite request line
    request_line = lines[0].split(' ')
    # return None if incorrect format
    if len(request_line) != 3:
        return None 
  
    method, path, version = request_line
    # Conver the url encoding back to utf-8 so that space and chinese characters can be handled
    path = unquote(path)

    # Put the rest of the headers in dictionary
    headers = {}
    for line in lines[1:]:
        if ': ' in line:
            key, value = line.split(': ', 1) 
            headers[key.lower()] = value

    return {
        "method": method,       
        "path": path,           
        "version": version,     
        "headers": headers,     
        "body": body_part
    }

# Check if the requested item is under assets/
def is_safe_path(requested_path):
    target_path = os.path.abspath(os.path.join(CWD, requested_path.strip('/')))
    # Check if the request is the cwd for convenience
    if target_path == CWD:
        return 1
    # Check if request is uder assets
    # print(ASSETS_DIR, target_path, os.path.commonpath([ASSETS_DIR, target_path]), os.path.commonpath([ASSETS_DIR, target_path]) == ASSETS_DIR)
    # print(1)
    return os.path.commonpath([ASSETS_DIR, target_path]) == ASSETS_DIR

# Create pre-defined error response.
def error_response(status_code):

    status_map = {
        400: "Bad Request",
        403: "Forbidden",
        404: "Not Found"
    }
    
    status_phrase = status_map.get(status_code, "Error")
    # Construct error message
    html_body = f"""<html>
                <head><title>{status_code} {status_phrase}</title></head>
                <body>
                <center><h1>{status_code} {status_phrase}</h1></center>
                <hr><center>Ain't Nobody Here but Us Chickens! </center>
                </body>
                </html>
                """

    headers = (
        f"HTTP/1.1 {status_code} {status_phrase}\r\n"
        "Content-Type: text/html\r\n"
        f"Content-Length: {len(html_body)}\r\n"
        "Connection: close\r\n\r\n"
    )
    
    full_response = headers + html_body
    return full_response.encode('utf-8')

# Write log
def write_log(client_ip, requested_file, status_code, txt:None):
    access_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    log_entry = f"IP: {client_ip} | Time: [{access_time}] | File: {requested_file} | Status: {status_code} | {txt}\n"
    # This log_lock is configured for multi threading to prevent race condition 
    # only one thread can write at a time
    try:
        with log_lock:
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write(log_entry)
    except Exception as e:
        print(f"Cannot write server log due to: {e}")

# Create a html page based on the items exists in /assets
def createHTML(local_dir_path, request_path="/", keep_alive=0):
    # if request path doesn't exist
    if not os.path.exists(local_dir_path) or not os.path.isdir(local_dir_path):
        return error_response(404)

    html = f"""<html>
            <head><title>Welcome to {request_path}</title></head>
            <body>
            <h1>This is {request_path}, what do you need?</h1>
            <hr>
            <ul>
            """

    # Read all items under dir and make a href path for them
    for item in os.listdir(local_dir_path):
        item_local_path = os.path.join(local_dir_path, item)
        # make the system path a href one
        href_path = request_path.rstrip('/') + '/' + item
        # Determine if the item is a file or dir
        if os.path.isdir(item_local_path):
            html += f'<li><a href="{href_path}/">{item}/</a></li>\n'
        else:
            html += f'<li><a href="{href_path}">{item}</a></li>\n'

    html += """</ul>
            <hr><center>Hey, do I know you?</center>
            </body>
            </html>
            """

    body_bytes = html.encode('utf-8')
    alive = "keep-alive" if keep_alive else "close"
    headers = (
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: text/html; charset=utf-8\r\n"
        f"Content-Length: {len(body_bytes)}\r\n"
        f"Connection: {alive}\r\n\r\n"
    )
    
    return headers.encode('utf-8') + body_bytes

Mainloop()