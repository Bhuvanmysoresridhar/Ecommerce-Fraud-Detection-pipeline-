from silver_cleaners.courier_events import clean_courier_events
from silver_cleaners.customers import clean_customers
from silver_cleaners.orders import clean_orders
from silver_cleaners.returns import clean_returns
from silver_cleaners.support_chats import clean_support_chats
from silver_cleaners.warehouse_scans import clean_warehouse_scans


CLEANERS = {
    "customers_raw": clean_customers,
    "orders_raw": clean_orders,
    "returns_raw": clean_returns,
    "warehouse_scans_raw": clean_warehouse_scans,
    "support_chats_raw": clean_support_chats,
    "courier_events_raw": clean_courier_events,
}
