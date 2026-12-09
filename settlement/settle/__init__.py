"""Settlement notification subsystem.

Online-switchable settlement notifications for ordinary one-shot RQ jobs.

A *source* is one independent RQ/Redis deployment. Two sources sharing the same
job id are settled independently because every key and every notification id is
namespaced by source.
"""

from .switchboard import Switchboard, UnknownReceiverError
from .ledger import Ledger, NotificationRecord, NotificationState, LedgerError
from .pump import DeliveryPump
from .receiver import ReceiverServer, ReceiverStore
from .manager import SettlementManager, settle_success, settle_failure
from .rq_integration import SettlementQueue, build_worker
from .client import SettlementClient, SettlementAPIError

__all__ = [
    'Switchboard',
    'UnknownReceiverError',
    'Ledger',
    'NotificationRecord',
    'NotificationState',
    'LedgerError',
    'DeliveryPump',
    'ReceiverServer',
    'ReceiverStore',
    'SettlementManager',
    'settle_success',
    'settle_failure',
    'SettlementQueue',
    'build_worker',
    'SettlementClient',
    'SettlementAPIError',
]
