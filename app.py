"""
PocketOption Real-Time Data Fetcher
Uses actual PocketOption session authentication
"""

import os
import time
import logging
from datetime import datetime
from threading import Event
from database import PriceDatabase
from pocketoption_api import PocketOptionAPI, get_asset_id, get_asset_name, ASSET_IDS

# Your authentication string from the document
AUTH_STRING = os.environ.get('POCKETOPTION_AUTH', r'''42["auth",{"session":"a:4:{s:10:\"session_id\";s:32:\"65de11c8b79b107f6af8fcbb45334081\";s:10:\"ip_address\";s:14:\"196.229.143.27\";s:10:\"user_agent\";s:111:\"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36\";s:13:\"last_activity\";i:1762898786;}0fb4ed358efd034ad3ff3e0602c8117d","isDemo":0,"uid":111169741,"platform":2,"isFastHistory":true,"isOptimized":true}]''')

class PocketOptionDataFetcher:
    def __init__(self, auth_string: str):
        self.auth_string = auth_string
        self.api = None
        self.db = PriceDatabase()
        self.stop_event = Event()
        
        # Setup logging
        self._setup_logging()
        
        # Asset configuration - using asset IDs
        self.monitored_assets = {
            'EURUSD_otc': 1,
            'GBPUSD_otc': 2,
            'USDJPY_otc': 3,
            'USDCHF_otc': 5,
            'USDCAD_otc': 6,
            'AUDUSD_otc': 4,
            'NZDUSD_otc': 7,
            'EURGBP_otc': 8,
            'EURJPY_otc': 9,
            'GBPJPY_otc': 10
        }
        
        # Timeframes in seconds
        self.timeframes = [60, 300, 900, 3600]
        
        # Tracking
        self.assets_subscribed = set()
        self.last_log_time = {}
        self.stats = {
            'candles_received': 0,
            'quotes_received': 0,
            'errors': 0,
            'start_time': time.time()
        }

    def _setup_logging(self):
        """Configure logging"""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('pocketoption_fetcher.log'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)

    def on_connected(self):
        """Callback when connected to PocketOption"""
        self.logger.info("=" * 70)
        self.logger.info("✅ Connected and Authenticated to PocketOption")
        self.logger.info("=" * 70)
        
        # Get session info
        session_info = self.api.get_session_info()
        self.logger.info(f"👤 User ID: {session_info.get('uid')}")
        self.logger.info(f"🎮 Demo Account: {session_info.get('is_demo')}")
        self.logger.info(f"🔑 Session ID: {session_info.get('session_id')}")
        self.logger.info("=" * 70)
        
        # Small delay before subscribing
        time.sleep(2)
        
        # Subscribe to all assets
        self.subscribe_to_assets()

    def on_disconnected(self):
        """Callback when disconnected"""
        self.logger.warning("❌ Disconnected from PocketOption")
        self.assets_subscribed.clear()

    def on_candle_update(self, data):
        """Handle incoming candle data"""
        try:
            # PocketOption candle format
            asset_id = data.get('asset') or data.get('a')
            period = data.get('period') or data.get('p')
            
            # Candle data might be nested
            candle = data.get('candle') or data.get('c') or data
            
            if not asset_id:
                return
            
            # Get asset name from ID
            asset_name = get_asset_name(asset_id)
            if not asset_name:
                self.logger.debug(f"Unknown asset ID: {asset_id}")
                return
            
            # Parse candle data
            timestamp = candle.get('time') or candle.get('t') or int(time.time())
            open_price = float(candle.get('open') or candle.get('o') or 0)
            high_price = float(candle.get('high') or candle.get('h') or candle.get('max') or 0)
            low_price = float(candle.get('low') or candle.get('l') or candle.get('min') or 0)
            close_price = float(candle.get('close') or candle.get('c') or 0)
            volume = float(candle.get('volume') or candle.get('v') or 0)
            
            if open_price == 0 or close_price == 0:
                return
            
            price_data = {
                'time': timestamp,
                'open': open_price,
                'max': high_price,
                'min': low_price,
                'close': close_price,
                'volume': volume
            }
            
            # Remove '_otc' suffix for database
            clean_asset = asset_name.replace('_otc', '')
            
            # Convert period to minutes
            period_minutes = (period or 60) // 60
            
            # Save to database
            success = self.db.save_price_data(clean_asset, price_data, period_minutes)
            
            if success:
                self.stats['candles_received'] += 1
                
                # Log periodically (every 60 seconds per asset)
                log_key = f"{asset_name}_{period}"
                current_time = time.time()
                last_log = self.last_log_time.get(log_key, 0)
                
                if current_time - last_log >= 60:
                    self.logger.info(
                        f"📊 {clean_asset} M{period_minutes}: "
                        f"O={open_price:.5f} H={high_price:.5f} "
                        f"L={low_price:.5f} C={close_price:.5f} "
                        f"[ID:{asset_id}]"
                    )
                    self.last_log_time[log_key] = current_time
            else:
                self.stats['errors'] += 1
                
        except Exception as e:
            self.logger.error(f"Error processing candle: {e}", exc_info=True)
            self.stats['errors'] += 1

    def on_price_update(self, data):
        """Handle real-time price quotes"""
        try:
            self.stats['quotes_received'] += 1
            
            # Log occasionally
            if self.stats['quotes_received'] % 100 == 0:
                asset_id = data.get('asset') or data.get('a')
                price = data.get('value') or data.get('v')
                asset_name = get_asset_name(asset_id) if asset_id else 'Unknown'
                self.logger.debug(f"💹 {asset_name}: {price}")
                
        except Exception as e:
            self.logger.error(f"Error processing quote: {e}")

    def subscribe_to_assets(self):
        """Subscribe to all monitored assets"""
        self.logger.info("=" * 70)
        self.logger.info("📈 Starting Subscriptions...")
        self.logger.info("=" * 70)
        
        total_subs = len(self.monitored_assets) * len(self.timeframes)
        current_sub = 0
        
        for asset_name, asset_id in self.monitored_assets.items():
            self.logger.info(f"📡 Subscribing to {asset_name} (ID: {asset_id})...")
            
            for period in self.timeframes:
                try:
                    success = self.api.subscribe_to_candles(asset_id, period)
                    
                    if success:
                        self.assets_subscribed.add(asset_name)
                        current_sub += 1
                        
                        period_min = period // 60
                        self.logger.info(
                            f"  ✅ M{period_min} subscribed "
                            f"({current_sub}/{total_subs})"
                        )
                    
                    time.sleep(0.3)  # Rate limiting
                    
                except Exception as e:
                    self.logger.error(f"  ❌ Failed M{period//60}: {e}")
                    self.stats['errors'] += 1
            
            # Small delay between assets
            time.sleep(0.5)
        
        self.logger.info("=" * 70)
        self.logger.info(f"✅ Subscriptions Complete: {len(self.assets_subscribed)} assets")
        self.logger.info("=" * 70)
        
        # Request historical data
        self._request_historical_data()

    def _request_historical_data(self):
        """Request historical candles for initial data"""
        self.logger.info("📚 Requesting historical data...")
        
        for asset_name, asset_id in self.monitored_assets.items():
            for period in self.timeframes:
                try:
                    self.api.get_candles(asset_id, period, count=100)
                    time.sleep(0.2)
                except Exception as e:
                    self.logger.error(f"Failed to get history for {asset_name}: {e}")

    def connect_and_start(self) -> bool:
        """Initialize and connect to API"""
        self.logger.info("=" * 70)
        self.logger.info("🚀 PocketOption Data Fetcher Starting...")
        self.logger.info("=" * 70)
        
        try:
            # Create API from auth string
            self.api = PocketOptionAPI.from_auth_string(self.auth_string)
            
            # Set callbacks
            self.api.on_connected = self.on_connected
            self.api.on_disconnected = self.on_disconnected
            self.api.on_candle_update = self.on_candle_update
            self.api.on_price_update = self.on_price_update
            
            # Connect
            if not self.api.connect():
                self.logger.error("❌ Failed to connect")
                return False
            
            return True
            
        except Exception as e:
            self.logger.error(f"❌ Initialization failed: {e}", exc_info=True)
            return False

    def print_stats(self):
        """Print statistics"""
        uptime = time.time() - self.stats['start_time']
        hours = int(uptime // 3600)
        minutes = int((uptime % 3600) // 60)
        
        self.logger.info("=" * 70)
        self.logger.info("📊 STATISTICS")
        self.logger.info("=" * 70)
        self.logger.info(f"⏱️  Uptime: {hours}h {minutes}m")
        self.logger.info(f"📈 Candles received: {self.stats['candles_received']:,}")
        self.logger.info(f"💹 Quotes received: {self.stats['quotes_received']:,}")
        self.logger.info(f"❌ Errors: {self.stats['errors']:,}")
        self.logger.info(f"🔗 Active subscriptions: {len(self.assets_subscribed)}")
        
        # Database stats
        try:
            db_stats = self.db.get_database_stats()
            self.logger.info(f"💾 Database records: {db_stats.get('total_records', 0):,}")
            self.logger.info(f"📊 Unique assets: {db_stats.get('unique_assets', 0)}")
        except Exception as e:
            self.logger.warning(f"Could not get database stats: {e}")
        
        self.logger.info("=" * 70)

    def start_fetching(self):
        """Main data fetching loop"""
        if not self.connect_and_start():
            return
        
        self.logger.info("✅ Data fetching started - Press Ctrl+C to stop")
        self.logger.info("")
        
        last_stats_time = time.time()
        reconnect_attempts = 0
        max_reconnect = 5
        
        try:
            while not self.stop_event.is_set():
                # Check connection
                if not self.api.is_connected():
                    self.logger.warning("⚠️ Connection lost - reconnecting...")
                    
                    if reconnect_attempts < max_reconnect:
                        reconnect_attempts += 1
                        wait_time = 5 * reconnect_attempts
                        self.logger.info(f"Waiting {wait_time}s before reconnect...")
                        time.sleep(wait_time)
                        
                        if self.connect_and_start():
                            self.logger.info("✅ Reconnected")
                            reconnect_attempts = 0
                        else:
                            self.logger.error(
                                f"❌ Reconnect failed "
                                f"({reconnect_attempts}/{max_reconnect})"
                            )
                    else:
                        self.logger.error("❌ Max reconnection attempts - stopping")
                        break
                else:
                    reconnect_attempts = 0
                
                # Print stats every 5 minutes
                current_time = time.time()
                if current_time - last_stats_time >= 300:
                    self.print_stats()
                    last_stats_time = current_time
                
                # Sleep
                self.stop_event.wait(1)
                
        except KeyboardInterrupt:
            self.logger.info("\n⚠️ Stopped by user (Ctrl+C)")
        except Exception as e:
            self.logger.error(f"❌ Unexpected error: {e}", exc_info=True)
        finally:
            self.stop()

    def stop(self):
        """Stop fetching and cleanup"""
        self.logger.info("🛑 Stopping...")
        self.stop_event.set()
        
        if self.api:
            self.api.disconnect()
        
        # Final stats
        self.print_stats()
        self.logger.info("✅ Stopped cleanly")


def main():
    """Main entry point"""
    print("=" * 70)
    print("  PocketOption Real-Time Data Fetcher")
    print("  Using Session Authentication")
    print("=" * 70)
    print()
    
    # Show available assets
    print("📊 Available Assets:")
    for name, id in ASSET_IDS.items():
        print(f"   {name:20} -> ID: {id}")
    print()
    
    print(f"📈 Monitoring {len(ASSET_IDS)} assets")
    print(f"⏱️  Timeframes: 1min, 5min, 15min, 1hour")
    print("=" * 70)
    print()
    
    # Create fetcher
    fetcher = PocketOptionDataFetcher(AUTH_STRING)
    
    try:
        fetcher.start_fetching()
    except KeyboardInterrupt:
        print("\n🛑 Stopping...")
        fetcher.stop()
    except Exception as e:
        print(f"❌ Fatal error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()
