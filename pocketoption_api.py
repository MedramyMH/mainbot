"""
PocketOption API Library - Correct Implementation
Uses actual PocketOption WebSocket protocol
"""

import json
import time
import logging
import websocket
import threading
from typing import Dict, List, Optional, Callable
from datetime import datetime

class PocketOptionAPI:
    def __init__(self, session_data: dict):
        """
        Initialize PocketOption API with session data
        
        Args:
            session_data: Dict containing session_id, uid, isDemo, etc.
        """
        self.session_data = session_data
        self.ws = None
        self.connected = False
        self.authenticated = False
        
        # WebSocket configuration
        self.ws_url = "wss://ws2.pocketoption.com/socket.io/?EIO=3&transport=websocket"
        
        # Callbacks
        self.on_connected = None
        self.on_disconnected = None
        self.on_price_update = None
        self.on_candle_update = None
        self.on_balance_update = None
        
        # Threading
        self.ws_thread = None
        self.stop_event = threading.Event()
        self.heartbeat_thread = None
        
        # Message tracking
        self.subscriptions = {}
        self.message_handlers = {}
        
        # Setup logging
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger("PocketOptionAPI")

    @classmethod
    def from_auth_string(cls, auth_string: str):
        """
        Create API instance from PocketOption auth string
        
        Args:
            auth_string: The auth message from PocketOption WebSocket
                        Format: 42["auth",{"session":"...","isDemo":0,"uid":"..."}]
        """
        try:
            # Remove the '42' prefix (Socket.IO message type)
            if auth_string.startswith('42'):
                auth_string = auth_string[2:]
            
            # Parse JSON array
            data = json.loads(auth_string)
            
            if len(data) >= 2 and data[0] == "auth":
                session_data = data[1]
                return cls(session_data)
            else:
                raise ValueError("Invalid auth string format")
                
        except Exception as e:
            raise ValueError(f"Failed to parse auth string: {e}")

    def connect(self) -> bool:
        """Connect to PocketOption WebSocket"""
        try:
            self.logger.info("Connecting to PocketOption WebSocket...")
            
            websocket.enableTrace(False)
            self.ws = websocket.WebSocketApp(
                self.ws_url,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close,
                on_open=self._on_open
            )
            
            self.stop_event.clear()
            self.ws_thread = threading.Thread(target=self.ws.run_forever, daemon=True)
            self.ws_thread.start()
            
            # Wait for connection
            for _ in range(15):
                if self.authenticated:
                    self.logger.info("✅ Successfully connected and authenticated")
                    return True
                time.sleep(1)
            
            if self.connected and not self.authenticated:
                self.logger.warning("Connected but not authenticated yet, continuing...")
                return True
                
            return False
            
        except Exception as e:
            self.logger.error(f"Connection error: {e}")
            return False

    def _on_open(self, ws):
        """WebSocket connection opened"""
        self.logger.info("✅ WebSocket connected")
        self.connected = True
        
        # Socket.IO expects specific initialization sequence
        # First message is usually '0' followed by '40' for namespace
        time.sleep(0.5)

    def _on_close(self, ws, close_status_code, close_msg):
        """WebSocket connection closed"""
        self.logger.warning(f"WebSocket closed: {close_status_code} - {close_msg}")
        self.connected = False
        self.authenticated = False
        
        if self.on_disconnected:
            self.on_disconnected()

    def _on_error(self, ws, error):
        """WebSocket error"""
        self.logger.error(f"WebSocket error: {error}")

    def _on_message(self, ws, message):
        """Handle incoming WebSocket messages"""
        try:
            # Socket.IO protocol handling
            if message == "0":
                # Server hello - send probe
                self.logger.debug("Received server hello")
                return
            
            if message.startswith("0{"):
                # Connection parameters
                self.logger.debug(f"Connection params: {message[1:]}")
                # Now send authentication
                self._authenticate()
                return
            
            if message == "40":
                # Namespace connection confirmed
                self.logger.debug("Namespace connected")
                return
            
            if message == "2":
                # Ping - respond with pong
                self._send_raw("3")
                return
            
            if message == "3":
                # Pong received
                return
            
            # Handle data messages (format: 42["event",{data}])
            if message.startswith("42"):
                self._handle_data_message(message[2:])
            elif message.startswith("43"):
                # Acknowledgment message
                self.logger.debug(f"Ack: {message}")
                
        except Exception as e:
            self.logger.error(f"Error processing message: {e}", exc_info=True)

    def _authenticate(self):
        """Send authentication message"""
        auth_msg = [
            "auth",
            self.session_data
        ]
        
        self._send_event(auth_msg)
        self.logger.info("📤 Sent authentication")

    def _handle_data_message(self, message: str):
        """Handle Socket.IO data messages"""
        try:
            data = json.loads(message)
            
            if not isinstance(data, list) or len(data) < 1:
                return
            
            event_name = data[0]
            event_data = data[1] if len(data) > 1 else {}
            
            self.logger.debug(f"Event [{event_name}]: {event_data}")
            
            # Handle different event types
            if event_name == "auth":
                self._handle_auth_response(event_data)
            elif event_name == "candles":
                self._handle_candle_data(event_data)
            elif event_name == "quote-generated":
                self._handle_price_update(event_data)
            elif event_name == "balance":
                self._handle_balance_update(event_data)
            elif event_name == "history":
                self._handle_history_data(event_data)
            elif event_name == "assets":
                self._handle_assets_data(event_data)
            else:
                # Generic handler for custom callbacks
                if event_name in self.message_handlers:
                    self.message_handlers[event_name](event_data)
                    
        except json.JSONDecodeError as e:
            self.logger.error(f"Failed to parse data message: {message}")
        except Exception as e:
            self.logger.error(f"Error handling data message: {e}", exc_info=True)

    def _handle_auth_response(self, data):
        """Handle authentication response"""
        if data.get('status') == 'success' or 'uid' in data:
            self.authenticated = True
            self.logger.info("✅ Authentication successful")
            
            # Start heartbeat
            self._start_heartbeat()
            
            if self.on_connected:
                self.on_connected()
        else:
            self.logger.error(f"❌ Authentication failed: {data}")

    def _handle_candle_data(self, data):
        """Handle candle data"""
        try:
            if self.on_candle_update:
                self.on_candle_update(data)
        except Exception as e:
            self.logger.error(f"Error in candle callback: {e}")

    def _handle_price_update(self, data):
        """Handle real-time price updates"""
        try:
            if self.on_price_update:
                self.on_price_update(data)
        except Exception as e:
            self.logger.error(f"Error in price callback: {e}")

    def _handle_balance_update(self, data):
        """Handle balance updates"""
        try:
            if self.on_balance_update:
                self.on_balance_update(data)
        except Exception as e:
            self.logger.error(f"Error in balance callback: {e}")

    def _handle_history_data(self, data):
        """Handle historical data"""
        self.logger.debug(f"Historical data: {data}")

    def _handle_assets_data(self, data):
        """Handle assets information"""
        self.logger.info(f"Assets data received: {len(data) if isinstance(data, list) else 'N/A'} items")

    def _start_heartbeat(self):
        """Start heartbeat to keep connection alive"""
        def heartbeat():
            while not self.stop_event.is_set() and self.connected:
                try:
                    self._send_raw("2")  # Send ping
                    time.sleep(25)
                except Exception as e:
                    self.logger.error(f"Heartbeat error: {e}")
                    break
        
        self.heartbeat_thread = threading.Thread(target=heartbeat, daemon=True)
        self.heartbeat_thread.start()
        self.logger.debug("❤️ Heartbeat started")

    def _send_raw(self, message: str):
        """Send raw message through WebSocket"""
        if self.connected and self.ws:
            try:
                self.ws.send(message)
            except Exception as e:
                self.logger.error(f"Error sending raw message: {e}")

    def _send_event(self, data: list):
        """Send Socket.IO event message"""
        message = "42" + json.dumps(data)
        self._send_raw(message)

    def subscribe_to_candles(self, asset: str, period: int = 60):
        """
        Subscribe to candle updates
        
        Args:
            asset: Asset ID (e.g., 1 for EURUSD_otc, 76 for BTCUSD)
            period: Period in seconds (60, 300, 900, 3600, etc.)
        """
        if not self.authenticated:
            self.logger.warning("Not authenticated yet")
            return False
        
        subscribe_msg = [
            "subscribe",
            {
                "asset": asset,
                "period": period
            }
        ]
        
        self._send_event(subscribe_msg)
        
        sub_key = f"{asset}:{period}"
        self.subscriptions[sub_key] = True
        
        self.logger.info(f"📈 Subscribed to asset {asset} period {period}s")
        return True

    def subscribe_multiple_candles(self, asset: str, periods: List[int]):
        """Subscribe to multiple timeframes for an asset"""
        for period in periods:
            self.subscribe_to_candles(asset, period)
            time.sleep(0.1)  # Small delay between subscriptions

    def unsubscribe_from_candles(self, asset: str, period: int = 60):
        """Unsubscribe from candle updates"""
        if not self.authenticated:
            return False
        
        unsubscribe_msg = [
            "unsubscribe",
            {
                "asset": asset,
                "period": period
            }
        ]
        
        self._send_event(unsubscribe_msg)
        
        sub_key = f"{asset}:{period}"
        if sub_key in self.subscriptions:
            del self.subscriptions[sub_key]
        
        self.logger.info(f"📉 Unsubscribed from asset {asset}")
        return True

    def get_candles(self, asset: str, period: int, count: int = 100):
        """Request historical candles"""
        if not self.authenticated:
            return False
        
        history_msg = [
            "history",
            {
                "asset": asset,
                "period": period,
                "count": count
            }
        ]
        
        self._send_event(history_msg)
        self.logger.info(f"📊 Requested {count} candles for asset {asset}")
        return True

    def register_handler(self, event_name: str, callback: Callable):
        """Register custom event handler"""
        self.message_handlers[event_name] = callback

    def is_connected(self) -> bool:
        """Check if connected and authenticated"""
        return self.connected and self.authenticated

    def get_session_info(self) -> Dict:
        """Get current session information"""
        return {
            'connected': self.connected,
            'authenticated': self.authenticated,
            'subscriptions': len(self.subscriptions),
            'session_id': self.session_data.get('session', {}).get('session_id') if isinstance(self.session_data.get('session'), dict) else 'N/A',
            'uid': self.session_data.get('uid'),
            'is_demo': self.session_data.get('isDemo', False)
        }

    def disconnect(self):
        """Disconnect from WebSocket"""
        self.logger.info("Disconnecting...")
        self.stop_event.set()
        
        if self.ws:
            self.ws.close()
        
        self.connected = False
        self.authenticated = False
        self.subscriptions.clear()
        self.logger.info("✅ Disconnected")


# Asset ID mappings (common pairs)
ASSET_IDS = {
    # Forex OTC
    'EURUSD_otc': 1,
    'GBPUSD_otc': 2,
    'USDJPY_otc': 3,
    'AUDUSD_otc': 4,
    'USDCHF_otc': 5,
    'USDCAD_otc': 6,
    'NZDUSD_otc': 7,
    'EURGBP_otc': 8,
    'EURJPY_otc': 9,
    'GBPJPY_otc': 10,
    
    # Crypto
    'BTCUSD': 76,
    'ETHUSD': 77,
    'LTCUSD': 78,
    'XRPUSD': 79,
    
    # Add more as needed
}

def get_asset_id(asset_name: str) -> Optional[int]:
    """Get asset ID by name"""
    return ASSET_IDS.get(asset_name)

def get_asset_name(asset_id: int) -> Optional[str]:
    """Get asset name by ID"""
    for name, id in ASSET_IDS.items():
        if id == asset_id:
            return name
    return None