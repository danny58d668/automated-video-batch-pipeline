from queueing import reconcile_handler


def lambda_handler(event, context):
    return reconcile_handler(event, context)
