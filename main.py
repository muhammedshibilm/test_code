import configparser
import json
import time
import threading
from datetime import datetime, timedelta, timezone
import re
import os
import glob
from typing import Generator, Tuple, Any, Dict, List
from paho.mqtt.client import CallbackAPIVersion
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.rest import ApiException
import logging
from logging.handlers import RotatingFileHandler, TimedRotatingFileHandler
from queue import Queue, Empty
from concurrent.futures import ThreadPoolExecutor
import signal
import sys
from paho.mqtt.properties import Properties
from paho.mqtt.packettypes import PacketTypes
from dotenv import load_dotenv
from datetime import date


# Load environment variables from .env file
load_dotenv()



BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "ARG_LOG_CONFIG.ini")


# Read configurations from config.ini
config = configparser.ConfigParser()
loaded_files = config.read(CONFIG_PATH)

# print("Loaded config files:", loaded_files)
# print("Available sections:", config.sections())


# Global shutdown flag
shutdown_flag = threading.Event()

# Session Management - 1 Minute Window
last_successful_connection = None
session_threshold_seconds = 60  # 1 minute



def clear_everything():
    """Clear all data on prolonged disconnect."""
    global devices_info, batch_points
    
    with devices_lock:
        old_count = len(devices_info)
        devices_info.clear()
    
    with batch_lock:
        batch_points.clear()
    
    # Empty the queue
    while not message_queue.empty():
        try:
            message_queue.get_nowait()
            message_queue.task_done()
        except:
            break
    
    logger.info(f"✓ Cleaned: {old_count} devices cleared | Queue empty | Batches cleared")



def signal_handler(signum, frame):
    """Handle shutdown signals gracefully."""
    if 'logger' in globals():
        logger.info("Shutdown signal received. Stopping gracefully...")

    shutdown_flag.set()

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

def cleanup_old_log_files(log_file_pattern, retention_days):
    """Clean up old log files based on retention policy."""
    try:
        cutoff_time = time.time() - (retention_days * 24 * 60 * 60)
        log_files = glob.glob(log_file_pattern + "*")
        
        deleted_count = 0
        for log_file in log_files:
            if os.path.isfile(log_file) and os.path.getmtime(log_file) < cutoff_time:
                try:
                    os.remove(log_file)
                    deleted_count += 1
                except OSError as e:
                    logger.error(f"Warning: Could not delete old log file {log_file}: {e}")
        
        if deleted_count > 0:
            logger.info(f"Cleaned up {deleted_count} old log files (older than {retention_days} days)")
            
    except Exception as e:
        logger.error(f"Warning: Error during log cleanup: {e}")

def setup_logging():
    """Set up logging with enhanced configuration options."""
    # Enhanced logging configuration
    log_level = config.get('logging', 'level', fallback='INFO').upper()
    log_to_file = config.getboolean('logging', 'log_to_file', fallback=True)
    log_to_console = config.getboolean('logging', 'log_to_console', fallback=True)
    log_file_name = config.get('logging', 'log_file', fallback='arg_logger.log')
    
    # New logging options
    console_level = config.get('logging', 'console_level', fallback=log_level).upper()
    file_level = config.get('logging', 'file_level', fallback=log_level).upper()
    
    # Log rotation options
    log_rotation_type = config.get('logging', 'rotation_type', fallback='size').lower()  # 'size' or 'time'
    log_max_size_mb = config.getint('logging', 'max_size_mb', fallback=10)  # MB
    log_backup_count = config.getint('logging', 'backup_count', fallback=5)
    log_rotation_when = config.get('logging', 'rotation_when', fallback='midnight')  # 'midnight', 'H', 'D'
    log_rotation_interval = config.getint('logging', 'rotation_interval', fallback=1)
    
    # Log retention policy
    log_retention_days = config.getint('logging', 'retention_days', fallback=30)
    
    # Verbose options
    verbose_mqtt = config.getboolean('logging', 'verbose_mqtt', fallback=False)
    verbose_influx = config.getboolean('logging', 'verbose_influx', fallback=True)
    
    # Create custom logger
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.DEBUG)  # Set to lowest level, handlers will filter
    
    # Clear any existing handlers
    logger.handlers.clear()
    
    # Format strings
    detailed_format = '%(asctime)s - %(threadName)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s'
    simple_format = '%(asctime)s - %(threadName)s - %(levelname)s - %(message)s'
    
    handlers_added = 0
    
    # Add console handler if enabled
    if log_to_console:
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(getattr(logging, console_level, logging.INFO))
        console_handler.setFormatter(logging.Formatter(simple_format))
        logger.addHandler(console_handler)
        handlers_added += 1
    
    # Add file handler if enabled
    if log_to_file:
        try:
            # Create log directory if it doesn't exist
            log_dir = os.path.dirname(log_file_name) if os.path.dirname(log_file_name) else '.'
            if log_dir != '.' and not os.path.exists(log_dir):
                os.makedirs(log_dir)
            
            # Clean up old log files based on retention policy
            if log_retention_days > 0:
                cleanup_old_log_files(log_file_name, log_retention_days)
            
            # Choose rotation handler based on configuration
            if log_rotation_type == 'time':
                file_handler = TimedRotatingFileHandler(
                    log_file_name,
                    when=log_rotation_when,
                    interval=log_rotation_interval,
                    backupCount=log_backup_count,
                    encoding='utf-8'
                )
            else:  # size-based rotation (default)
                max_bytes = log_max_size_mb * 1024 * 1024
                file_handler = RotatingFileHandler(
                    log_file_name,
                    maxBytes=max_bytes,
                    backupCount=log_backup_count,
                    encoding='utf-8'
                )
            
            file_handler.setLevel(getattr(logging, file_level, logging.INFO))
            file_handler.setFormatter(logging.Formatter(detailed_format))
            logger.addHandler(file_handler)
            handlers_added += 1
            
        except Exception as e:
            logger.error(f"Warning: Could not set up file logging: {e}")
            if not log_to_console:
                # Fallback to console if file logging fails and console is disabled
                console_handler = logging.StreamHandler(sys.stdout)
                console_handler.setLevel(getattr(logging, log_level, logging.INFO))
                console_handler.setFormatter(logging.Formatter(simple_format))
                logger.addHandler(console_handler)
                handlers_added += 1
                logger.error("Fallback: Enabled console logging due to file logging failure")
    
    # Ensure at least one handler exists
    if handlers_added == 0:
        logger.warning("Warning: No logging handlers configured successfully")
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.WARNING)
        console_handler.setFormatter(logging.Formatter(simple_format))
        logger.addHandler(console_handler)
        logger.warning("Logging configuration failed - using fallback console handler")
    
    # Set module-level verbose flags
    logger.verbose_mqtt = verbose_mqtt
    logger.verbose_influx = verbose_influx
    
    return logger


def env_path_geter(path: str) -> str:
    if os.path.exists(path):
        with open(path, "r") as f:
            return f.read().strip()
    else:
        raise Exception("InfluxDB token not found in Docker secret.")



# Set up logging
logger = setup_logging()


# InfluxDB configuration
influx_url = os.getenv("INFLUXDB_URL")
influx_token = os.getenv("INFLUXDB_TOKEN")
influx_org =  os.getenv("INFLUXDB_ORG")
influx_bucket = os.getenv("INFLUXDB_BUCKET")
max_log_data = int(config['influxdb'].get('max_log_data', 100))
data_period = int(config['influxdb'].get('data_period', 15))
batch_size = int(config['influxdb'].get('batch_size', 50))
batch_timeout = int(config['influxdb'].get('batch_timeout', 5))



# MQTT configuration
mqtt_broker = os.getenv("MQTT_BROKER")
mqtt_port = os.getenv("MQTT_PORT") and int(os.getenv("MQTT_PORT")) or 1883
mqtt_topic = os.getenv("MQTT_TOPIC", "application/+/device/+/event/up")
mqtt_username = os.getenv("MQTT_USERNAME")
mqtt_password = os.getenv("MQTT_PASSWORD")
mqtt_keepalive = int(config['mqtt'].get('keepalive', 80))  # Keep-alive at 80 seconds
mqtt_qos = int(config['mqtt'].get('qos', 1))
mqtt_client_id =  os.getenv("MQTT_CLIENT_ID") or f"arg_logger_{int(time.time())}"


# Session expiry should be slightly longer than keepalive to allow reconnection
mqtt_session_expiry = int(config['mqtt'].get('session_expiry', 100))  # 100 seconds

# Processing configuration
max_workers = int(config.get('processing', 'max_workers', fallback=4))
queue_size = int(config.get('processing', 'queue_size', fallback=1000))

# Device configuration
allowed_device_prefix = config['device']['allowed_device_prefix']
allowed_device_prefixes = [prefix.strip() for prefix in allowed_device_prefix.split(',')]

# Application configuration
allowed_application_name = config['application'].get('name', 'DefaultApp')


# Initialize InfluxDB client with connection pooling
influx_client = InfluxDBClient(
    url=influx_url, 
    token=influx_token, 
    org=influx_org,
    timeout=30000,
    enable_gzip=True
)

# Check influxdb connection
try:
    health = influx_client.health()
    if health.status != "pass":
        logger.error(f"InfluxDB health check failed: {health.message}")
        sys.exit(1)
    else:
        logger.info("Connected to InfluxDB successfully")
except Exception as e:
    logger.error(f"Failed to connect to InfluxDB: {e}")
    sys.exit(1)

write_api = influx_client.write_api(write_options=SYNCHRONOUS)

# Thread-safe device info storage
devices_info = {}
devices_lock = threading.Lock()

# Message processing queue
message_queue = Queue(maxsize=queue_size)

# Batch processing
batch_points = []
batch_lock = threading.Lock()
last_batch_time = time.time()



def get_day_window(target_date: date):
    start = datetime.combine(target_date, datetime.min.time(), tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    return start, end


def midnight_script(target_date: date):
    start, end = get_day_window(target_date)

    query = f'''
    from(bucket: "thettiyar")
      |> range(start: time(v: "{start.isoformat()}"),
               stop: time(v: "{end.isoformat()}"))
      |> filter(fn: (r) => r._measurement == "device_uplink")
      |> filter(fn: (r) => r._field == "f_cnt")
      |> filter(fn: (r) => r.dev_eui == "46737cffb5586bc6")
      |> sort(columns: ["_time"])
    '''

    missing_data = []
    total_data = 0

    query_api = influx_client.query_api()
    result = query_api.query(org=influx_org, query=query)

    for table in result:
        records = table.records
        total_data += len(records)

        for i in range(1, len(records)):
            prev = records[i - 1]
            curr = records[i]

            prev_fcnt = prev.get_value()
            curr_fcnt = curr.get_value()

            diff = curr_fcnt - prev_fcnt

            # RESET
            if diff < 0:
                logger.warning(
                    f"[RESET] {prev['_time']} → {curr['_time']} "
                    f"({prev_fcnt} → {curr_fcnt})"
                )
                continue

            # DUPLICATE
            if diff == 0:
                logger.warning(
                    f"[DUPLICATE] fCnt {curr_fcnt} at {curr['_time']}"
                )
                continue

            # GAP
            if diff > 1:
                for k in range(1, diff):
                    missing_time = prev["_time"] + timedelta(minutes=data_period * k)
                    missing_data.append({
                        "expected_fcnt": prev_fcnt + k,
                        "expected_time": missing_time
                    })

    logger.info(f"[MIDNIGHT] {target_date} processed {total_data} points")

    for m in missing_data:
        logger.error(
            f"[MISSING] fCnt {m['expected_fcnt']} @ {m['expected_time']}"
        )


def midnight_scheduler():
    last_run_date = None

    while not shutdown_flag.is_set():
        now = datetime.now(timezone.utc)

        # Detect midnight
        if now.hour == 0 and now.minute == 0:
            today = now.date()

            # Ensure it runs ONCE per day
            if last_run_date != today:
                target_date = today - timedelta(days=1)
                logger.info(f"Running midnight audit for {target_date}")
                midnight_script(target_date)
                last_run_date = today

        time.sleep(30)






def flatten_object(obj: dict, prefix: str = '') -> Generator[Tuple[str, Any], None, None]:
    """Flatten a nested dictionary or list into key-value pairs with underscored keys."""
    end_with_key = {'_log', 'voltage', 'current','_rise_rate'}  # Keys to skip if they end with these suffixes
    start_with_key = {'total'}
    if obj is None:
        return None
    for key, value in obj.items():
        if (any(key.endswith(suffix) for suffix in end_with_key) or
            any(key.startswith(prefix) for prefix in start_with_key)):
            continue

        if isinstance(value, dict):
            yield from flatten_object(value, prefix + key + '_')
        elif isinstance(value, list):
            continue
        else:
            yield prefix + key, value

def extract_log_data(obj: dict) -> Dict[str, List]:
    """Extract all log arrays from the object."""
    log_data = {}
    if obj is None:
        return log_data
    for key, value in obj.items():
        if key.endswith('_log') and isinstance(value, list):
            log_data[key] = value
    return log_data

def adjust_fractional_seconds(timestamp_str: str) -> str:
    """Adjust ISO timestamp to ensure compatibility with fromisoformat."""
    if timestamp_str.endswith('Z'):
        timestamp_str = timestamp_str[:-1] + '+00:00'
    match = re.search(r'(\.\d+)([+-]\d{2}:\d{2})', timestamp_str)
    if match:
        fractional = match.group(1)
        tz = match.group(2)
        fractional = fractional.ljust(7, '0')[:7]
        timestamp_str = timestamp_str.replace(match.group(0), fractional + tz)
    return timestamp_str

def get_device_info(devices, dev_eui):
    """Thread-safe device info retrieval."""
    with devices_lock:
        return devices.get(dev_eui, None)

def update_device_info(device_info_list, dev_eui, device_name, application_name):
    """Thread-safe device info update with enhanced log tracking."""
    with devices_lock:
        device = None
        for d in device_info_list.values():
            if d['devEUI'] == dev_eui:
                device = d
                break
                
        if device:
            updated = False
            if device['deviceName'] != device_name:
                if logger.verbose_mqtt:
                    logger.info(f"Updating deviceName for EUI {dev_eui}: {device['deviceName']} -> {device_name}")
                device['deviceName'] = device_name
                updated = True
            if device['applicationName'] != application_name:
                if logger.verbose_mqtt:
                    logger.info(f"Updating applicationName for EUI {dev_eui}: {device['applicationName']} -> {application_name}")
                device['applicationName'] = application_name
                updated = True
        else:
            device_info_list[dev_eui] = {
                'devEUI': dev_eui,
                'deviceName': device_name,
                'applicationName': application_name,
                'fCnt': -1,
            }


def add_to_batch(points):
    """Add points to batch for bulk processing."""
    global batch_points, last_batch_time
    
    with batch_lock:
        batch_points.extend(points)
        
        should_flush = (
            len(batch_points) >= batch_size or 
            time.time() - last_batch_time > batch_timeout
        )
        
        if should_flush:
            points_to_write = batch_points.copy()
            batch_points.clear()
            last_batch_time = time.time()
            
            threading.Thread(target=write_batch_to_influx, args=(points_to_write,), daemon=True).start()

def write_batch_to_influx(points):
    """Write a batch of points to InfluxDB."""
    if not points:
        return
        
    max_retries = 3
    for attempt in range(max_retries):
        try:
            write_api.write(bucket=influx_bucket, org=influx_org, record=points)
            # if logger.verbose_influx:
            #     logger.info(f"Successfully wrote batch of {len(points)} points to InfluxDB")
            return
        except ApiException as e:
            logger.error(f"InfluxDB API error (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)
        except Exception as e:
            logger.error(f"InfluxDB connection error (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)
    
    logger.error(f"Failed to write batch of {len(points)} points after {max_retries} attempts")
def process_missed_log_data(device, fcnt, fcnt_difference, log_data, timestamp, tags, data_period, max_log_data):
    """Process missed data for all log types in the device."""
    points = []

    first_key = next(iter(log_data))
    max_log_data = len(log_data[first_key])
    
    if fcnt_difference <= 1:
        return points
    
    data_to_process = min(fcnt_difference - 1, max_log_data)
    if fcnt_difference - 1 > max_log_data:
        logger.warning(f"fCnt difference ({fcnt_difference - 1}) exceeds max_log_data for {device['devEUI']}")
    
    for log_name, log_values in log_data.items():
        if not log_values:
            continue 
            
        base_name = log_name[:-4]
        modified_key = base_name if not base_name.startswith('rain') else 'rainfall'
        measurement = f"device_frmpayload_data_{modified_key}"
        
        for i in range(data_to_process):
            if i < len(log_values):
                time_offset = timedelta(minutes=data_period * (i + 1))
                missed_timestamp = timestamp - time_offset
                
                point = Point(measurement) \
                    .time(missed_timestamp, WritePrecision.NS) \
                    .field("value", float(log_values[i]))
                
                for tag_key, tag_value in tags.items():
                    point.tag(tag_key, tag_value)
                
                points.append(point)
        
        if logger.verbose_influx and data_to_process > 0:
            logger.info(f"Injected {data_to_process} missed {base_name} entries for {device['devEUI']}")
    
    return points

def process_message_data(msg_data):
    """Process a single message (runs in thread pool)."""
    payload, msg_topic = msg_data
    dev_eui = "unknown"
    try:

        dev_eui = payload.get('devEUI', 'unknown')
        device_name = payload.get('deviceName', 'unknown')
        application_name = payload.get('applicationName', 'unknown')
        fcnt = payload.get('fCnt', 0)

        # print(f"Processing message for devEUI: {dev_eui}, fCnt: {fcnt}")
        # print(f"Application Name: {application_name}")
        # print(f"Device Name: {device_name}")
        # print(f"FCNT: {fcnt}")

        if not application_name.startswith(allowed_application_name):
            # if logger.verbose_mqtt:
                # logger.debug(f"Application {application_name} does not match naming convention. Skipping.")
            return

        if not device_name.startswith(tuple(allowed_device_prefixes)):
            # if logger.verbose_mqtt:
            #     logger.debug(f"Device {device_name} does not match allowed prefixes. Skipping.")
            return


        update_device_info(devices_info, dev_eui, device_name, application_name)
        # print("device info dictionary updated" , devices_info)
        device = get_device_info(devices_info, dev_eui)
        # print("Fetched device info: ", device)

        timestamp = datetime.utcnow()
        if 'rxInfo' in payload and payload['rxInfo'] and 'time' in payload['rxInfo'][0]:
            time_str = payload['rxInfo'][0]['time']
            adjusted_time_str = adjust_fractional_seconds(time_str)
            timestamp = datetime.fromisoformat(adjusted_time_str)

        # print("Message timestamp: ", timestamp)
        tags = {
            "application_name": application_name,
            "device_name": device_name,
            "dev_eui": dev_eui,
            "f_port": str(payload.get('fPort', 0)),
        }

        obj = payload.get('object', {})
        flattened = list(flatten_object(obj))
        log_data = extract_log_data(obj)

        # print("Flattened data: ", flattened)
        # print("Extracted log data: ", log_data)

        points = []
        
        if device and device['fCnt'] != -1:
            fcnt_difference = fcnt - device['fCnt']
            
            if fcnt_difference < 0:
                logger.warning(
                    f"Device RESET detected for {dev_eui}: "
                    f"fCnt went from {device['fCnt']} to {fcnt}. "
                    f"Resetting tracking and skipping gap detection."
                )
            elif fcnt_difference == 0:
                logger.warning(f"Duplicate fCnt {fcnt} for {dev_eui} - possible retransmission. Skipping.")
                return
            elif fcnt_difference > 1:
                logger.info(
                    f"fCnt gap detected for {dev_eui}: "
                    f"previous {device['fCnt']}, current {fcnt}, difference {fcnt_difference}"
                )
               
                if len(log_data) > 0:
                    missed_points = process_missed_log_data(
                        device, fcnt, fcnt_difference, log_data,
                        timestamp, tags, data_period, max_log_data
                    )
                    points.extend(missed_points)
                else:
                    logger.warning(f"Missed log data for {dev_eui}: {fcnt_difference} points")
            # else:
            #     if logger.verbose_mqtt:
            #         logger.debug(f"Normal fCnt sequence for {dev_eui}: {device['fCnt']} -> {fcnt}")

        if device:
            with devices_lock:
                device['fCnt'] = fcnt
        
        for key, value in flattened:
            measurement = f"device_frmpayload_data_{key}"
            point = Point(measurement).time(timestamp , WritePrecision.NS)
            for tag_key, tag_value in tags.items():
                point.tag(tag_key, tag_value)
            point.field("value", float(value) if isinstance(value, (int, float)) else str(value))
            points.append(point)

        

        if flattened is not None and len(flattened) > 0:
            if 'rxInfo' in payload and payload['rxInfo'] and 'txInfo' in payload:
                uplink_tags = {
                    "application_name": application_name,
                    "device_name": device_name,
                    "dev_eui": dev_eui,
                }
                uplink_fields = {
                    "rssi": int(payload['rxInfo'][0].get('rssi', 0)),
                    "snr": int(payload['rxInfo'][0].get('loRaSNR', 0)),
                    "f_cnt": int(fcnt)
                }
                uplink_point = Point("device_uplink").time(timestamp)
                for tag_key, tag_value in uplink_tags.items():
                    uplink_point.tag(tag_key, tag_value)
                for field_key, field_value in uplink_fields.items():
                    uplink_point.field(field_key, field_value)
                points.append(uplink_point)



        if points:
            add_to_batch(points)
        elif logger.verbose_influx:
            logger.warning(f"No points generated for devEUI: {dev_eui}")

    except Exception as e:
        logger.error(f"Error processing message for devEUI {dev_eui}: {str(e)}")

def message_processor():
    """Background thread to process messages from queue."""
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="MsgProcessor") as executor:
        while not shutdown_flag.is_set():
            try:
                msg_data = message_queue.get(timeout=1.0)
                executor.submit(process_message_data, msg_data)
                message_queue.task_done()
            except Empty:
                continue
            except Exception as e:
                logger.error(f"Error in message processor: {e}")

def batch_flusher():
    """Background thread to periodically flush batches."""
    while not shutdown_flag.is_set():
        time.sleep(batch_timeout)
        
        with batch_lock:
            if batch_points and time.time() - last_batch_time > batch_timeout:
                points_to_write = batch_points.copy()
                batch_points.clear()
                
                if points_to_write:
                    threading.Thread(target=write_batch_to_influx, args=(points_to_write,), daemon=True).start()

# MQTT connection state tracking
mqtt_connected = threading.Event()


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code != 0:
        logger.error(f"Failed to connect: {reason_code}")
        return

    logger.info(f"Connected to MQTT broker at {mqtt_broker}:{mqtt_port}")

    if flags.session_present:
        logger.info("MQTT session resumed")
    else:
        logger.info("New MQTT session")

    client.subscribe(mqtt_topic, qos=mqtt_qos)


def on_subscribe(client, userdata, mid, reason_code_list, properties):
    """Callback for subscription acknowledgment from broker."""
    if reason_code_list[0].is_failure:
        logger.error(f"Broker rejected subscription to {mqtt_topic}: {reason_code_list[0]}")
    else:
        logger.info(f"Successfully subscribed to {mqtt_topic} with QoS {reason_code_list[0].value}")


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    global last_disconnection_time

    disconnect_timestamp = time.time()
    mqtt_connected.clear()
    last_disconnection_time = disconnect_timestamp

    logger.info("=== on_disconnect called ===")
    logger.info(f"reason_code: {reason_code}")
    logger.info(f"disconnect_flags: {disconnect_flags}")


    if disconnect_flags.is_disconnect_packet_from_server:
        logger.warning("Disconnect initiated by broker — clearing state")
        clear_everything()
    else:
        logger.info("Disconnect initiated by client or network — preserving state")

    if last_successful_connection is not None:
        logger.info(
            f"Time since last connection: "
            f"{disconnect_timestamp - last_successful_connection:.2f}s"
        )
    else:
        logger.info("Disconnect occurred before first successful connection")

    if reason_code == 0:
        logger.info("Disconnected from MQTT broker gracefully")
    else:
        logger.warning(
            f"Unexpected MQTT disconnect ({reason_code}) — auto-reconnect will occur"
        )


def on_message(client, userdata, msg):
    """MQTT message callback."""
 
    
    try:
        
        payload = json.loads(msg.payload.decode('utf-8'))
        
        try:
            message_queue.put_nowait((payload, msg.topic))
        except:
            logger.warning("Message queue full, dropping message")
            
    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error: {e}")
    except Exception as e:
        logger.error(f"Error in on_message: {e}")

mqtt_reconnect_delay = 1

connect_props = Properties(PacketTypes.CONNECT)
connect_props.SessionExpiryInterval = mqtt_session_expiry  # Use configured session expiry

try:
    client = mqtt.Client(
        callback_api_version=CallbackAPIVersion.VERSION2,
        client_id=mqtt_client_id,
        protocol=mqtt.MQTTv5
    )

    
except Exception as e:
    logger.error(f"Failed to create MQTT client: {e}")
    client = mqtt.Client(
        callback_api_version=CallbackAPIVersion.VERSION2,
        client_id=mqtt_client_id,
        protocol=mqtt.MQTTv5
    )

# Configure socket timeout for faster disconnect detection
# This is the KEY to fast reconnection

client.username_pw_set(mqtt_username, mqtt_password)
client.on_connect = on_connect
client.on_subscribe = on_subscribe
client.on_disconnect = on_disconnect
client.on_message = on_message

try:
    client.connect(mqtt_broker, mqtt_port, keepalive=mqtt_keepalive, properties=connect_props)
except Exception as e:
    logger.error(f"Failed to connect to MQTT broker: {e}")
    sys.exit(1)

client.loop_start()
client.reconnect_delay_set(min_delay=1, max_delay=5)  # Reconnect between 1-5 seconds


processor_thread = threading.Thread(target=message_processor, name="MessageProcessor", daemon=False)
flusher_thread = threading.Thread(target=batch_flusher, name="BatchFlusher", daemon=False)
midnight_thread = threading.Thread(target=midnight_scheduler, name="MidnightScheduler", daemon=True)


processor_thread.start()
flusher_thread.start()
midnight_thread.start()



try:
    while not shutdown_flag.is_set():
        shutdown_flag.wait(timeout=1)
            
except KeyboardInterrupt:
    logger.info("Keyboard interrupt received")
except Exception as e:
    logger.error(f"Unexpected error in main loop: {e}")

finally:
    logger.info("Initiating graceful shutdown...")
    shutdown_flag.set()
    
    try:
        client.loop_stop()
        client.disconnect()
        logger.info("MQTT client disconnected")
    except Exception as e:
        logger.warning(f"Error disconnecting MQTT: {e}")
    
    with batch_lock:
        if batch_points:
            logger.info(f"Flushing {len(batch_points)} remaining points...")
            write_batch_to_influx(batch_points)
    
    logger.info("Waiting for message queue to empty...")
    try:
        message_queue.join()
        logger.info("All messages processed")
    except Exception as e:
        logger.warning(f"Error waiting for queue: {e}")
    
    try:
        influx_client.close()
        logger.info("InfluxDB client closed")
    except Exception as e:
        logger.warning(f"Error closing InfluxDB: {e}")
    
    logger.info("Shutdown complete")