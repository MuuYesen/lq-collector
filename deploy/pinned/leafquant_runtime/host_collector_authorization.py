"""Shared host Collector authorization frame shape (gate + Collector must match)."""
COLLECTION_SCHEMA = 'leafquant.host-collector-authorization.v1'
COLLECTION_OPS = frozenset({
    'authorize_collection',
    'authorize_market',
    'authorize_account',
})


def build_collection_request(op, *, running_only=False):
    if op not in COLLECTION_OPS:
        raise ValueError('unsupported collection authorization op')
    request = {'schema': COLLECTION_SCHEMA, 'op': op}
    if running_only is True:
        request['running_only'] = True
    elif running_only not in (False, None):
        raise ValueError('running_only must be true when present')
    return request


def parse_collection_request(request):
    """Validate an inbound frame; return (op, running_only)."""
    if not isinstance(request, dict):
        raise ValueError('unsupported host request')
    running_only = False
    if 'running_only' in request:
        if request['running_only'] is not True or set(request) != {'schema', 'op', 'running_only'}:
            raise ValueError('unsupported host request')
        running_only = True
        request = {'schema': request['schema'], 'op': request['op']}
    elif set(request) != {'schema', 'op'}:
        raise ValueError('unsupported host request')
    if request['schema'] != COLLECTION_SCHEMA or request['op'] not in COLLECTION_OPS:
        raise ValueError('unsupported host request')
    return request['op'], running_only