"""Private error arguments/locals never enter bounded Collector diagnostics."""
import asyncio,json,sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parents[1]/'bridge'))

class SourceDiagnosticTests(unittest.TestCase):
    def test_invalid_size_categories_are_counts_only_and_do_not_coerce_other_types(self):
        from generic_collector.runtime import safe_depth_frame
        values=[0,-1,2**64,'0','-2',str(2**64),True,None,'PRIVATE-SIZE',1]
        result=safe_depth_frame(dict(newQuotes=[dict(id=i+1,bid=1,size=value)for i,value in enumerate(values)],deletedQuotes=[]))
        size=result['fields']['size']
        self.assertEqual(size['invalid_u64'],9)
        self.assertEqual(size['invalid_u64_classes'],dict(zero=2,negative=2,u64_overflow=2,other=3))
        wire=json.dumps(result)
        for secret in ('PRIVATE-SIZE',str(2**64)):
            self.assertNotIn(secret,wire)

    def test_formal_native_reasons_are_exact_and_private_suffixes_stay_unknown(self):
        from generic_collector.runtime import safe_exception
        cases={'invalid depth deletion':'native_depth_invalid_deletion',
               'crossed depth book':'native_depth_crossed_book',
               'Open API account is not authenticated':'native_account_not_authenticated',
               'Account processing epoch failed; recreate session':'native_acquire_epoch_failed'}
        for message,code in cases.items():
            self.assertEqual(safe_exception(ValueError(message),'adapter')['chain'][0]['reason'],code)
            self.assertIsNone(safe_exception(ValueError(message+' PRIVATE'),'adapter')['chain'][0]['reason'])

    def test_depth_structure_has_no_values_or_cumulative_book(self):
        from generic_collector.runtime import safe_depth_frame
        payload=dict(ctidTraderAccountId='PRIVATE-ACCOUNT',symbolId=10026,
            newQuotes=[dict(id='900000000012345',bid='12345678901',size='7777777777'),
                       dict(id='900000000012345',ask=True,size='0')],deletedQuotes=['900000000012345'])
        value=safe_depth_frame(payload)
        self.assertEqual(value['new_count'],2);self.assertEqual(value['delete_count'],1)
        self.assertTrue(value['duplicate_new_ids']);self.assertTrue(value['new_delete_overlap'])
        self.assertEqual(value['side_masks'],[1,2])
        self.assertEqual(value['fields']['ask']['invalid_u64'],1)
        self.assertEqual(value['fields']['size']['invalid_u64'],1)
        wire=json.dumps(value)
        for secret in ('PRIVATE-ACCOUNT','900000000012345','12345678901','7777777777'):
            self.assertNotIn(secret,wire)
        self.assertLessEqual(len(wire),1100)
        self.assertFalse(safe_depth_frame(dict(newQuotes=[],deletedQuotes=[]))['new_delete_overlap'])



    def test_safe_chain_keeps_only_fixed_reason_and_code_location(self):
        from generic_collector.runtime import safe_exception
        def inner():raise ValueError('Depth size loses instrument precision')
        try:
            try:inner()
            except ValueError as error:raise RuntimeError('PRIVATE-TOKEN-DO-NOT-LOG')from error
        except RuntimeError as error:value=safe_exception(error,'adapter')
        assert value['phase']=='adapter'and [c['error_class']for c in value['chain']]==['RuntimeError','ValueError']
        assert value['chain'][1]['reason']=='depth_size_precision'
        wire=json.dumps(value);assert 'PRIVATE-TOKEN'not in wire and 'Depth size loses'not in wire and str(Path.cwd())not in wire
        assert all(len(c['frames'])<=4 for c in value['chain'])
        assert all(set(f)=={'module','function','line'}for c in value['chain']for f in c['frames'])

    def test_gateway_error_code_becomes_the_fixed_reason_and_the_message_stays_out(self):
        from generic_collector.runtime import safe_exception
        class GatewayError(Exception):
            def __init__(self,code,message):super().__init__(message);self.code=code
        value=safe_exception(GatewayError('QUOTE_GAP','MT5 quote stream is not contiguous PRIVATE'),'data_output')
        assert value['chain'][0]['reason']=='quote_gap'and 'PRIVATE'not in json.dumps(value)
        assert safe_exception(GatewayError('not a code!','x'),'data_output')['chain'][0]['reason']is None

    def test_error_diagnostic_detail_is_bounded_and_typed(self):
        from generic_collector.runtime import safe_exception
        error=RuntimeError('PRIVATE');error.diagnostic=dict(previous_session='s-1',next_session='s-1',previous_sequence=5,next_sequence=9,missing=3,
            secret='has spaces and PRIVATE',BadKey=1,nested={'a':1})
        item=safe_exception(error,'data_output')['chain'][0]
        assert item['detail']==dict(previous_session='s-1',next_session='s-1',previous_sequence=5,next_sequence=9,missing=3)
        assert 'PRIVATE'not in json.dumps(item)
        too_many=RuntimeError('x');too_many.diagnostic={f'k{i}'.replace('0','a'):i for i in range(9)}
        assert 'detail'not in safe_exception(too_many,'data_output')['chain'][0]

    def test_authority_error_is_still_unknown_and_never_creates_adapter(self):
        from generic_collector.runtime import run_source
        async def run():
            stop=asyncio.Event();seen=[];statuses=[]
            async def authorize():raise ConnectionError('PRIVATE-AUTH-ARG')
            async def diagnostic(value):seen.append(value);stop.set()
            async def report(value):statuses.append(value)
            def factory():raise AssertionError('Unknown must not create native owner')
            await run_source(factory,authorize,lambda event:None,stop,report=report,on_error=diagnostic)
            assert statuses==['unknown']and seen[0]['phase']=='authority'and 'PRIVATE-AUTH-ARG'not in json.dumps(seen)
        asyncio.run(run())

    def test_factory_error_keeps_original_class_and_diagnostic(self):
        from generic_collector.runtime import run_source
        async def run():
            stop=asyncio.Event();seen=[];statuses=[]
            async def authorize():return 'authorized'
            async def report(value):statuses.append(value)
            async def diagnostic(value):seen.append(value);stop.set()
            def factory():raise ValueError('PRIVATE-FACTORY-ARG')
            await run_source(factory,authorize,lambda event:None,stop,report=report,on_error=diagnostic)
            assert statuses==['authorized','source_ValueError']and seen[0]['phase']=='factory'
            assert 'PRIVATE-FACTORY-ARG'not in json.dumps(seen)
        asyncio.run(run())

    def test_broken_diagnostic_does_not_mask_adapter_error_or_release(self):
        from generic_collector.runtime import run_source
        async def run():
            stop=asyncio.Event();statuses=[];closed=[]
            class Adapter:
                async def run(self,emit,local):raise ValueError('PRIVATE-ADAPTER-ARG')
                async def close(self):closed.append(True);return dict(worker_exited=True,inflight_drained=True,writer_released=True)
            async def authorize():return 'authorized'
            async def diagnostic(value):raise OSError('PRIVATE-DIAGNOSTIC-ARG')
            async def report(value):
                statuses.append(value)
                if value.startswith('source_'):stop.set()
            await run_source(Adapter,authorize,lambda event:None,stop,report=report,on_error=diagnostic)
            assert 'source_ValueError'in statuses and closed==[True]
        asyncio.run(run())

    def test_current_diagnostic_ring_is_bounded_and_does_not_refresh_source_clocks(self):
        from generic_collector.health import Health
        from generic_collector.runtime import safe_exception
        import tempfile
        with tempfile.TemporaryDirectory()as directory:
            health=Health(directory,'fixture-source')
            health.update('market',symbol='BTCUSD',native_received_ns=123,quote_received_ns=124,websocket=True)
            before=dict(health.current['symbols']['BTCUSD'])
            for _ in range(100):health.record_diagnostic(safe_exception(ValueError('PRIVATE-ARG'),'adapter'))
            assert health.current['symbols']['BTCUSD']==before
            assert len(health.current['source_diagnostics'])<=4 and len(json.dumps(health.current['source_diagnostics'],separators=(',',':')).encode())<=4096
            assert 'PRIVATE-ARG'not in json.dumps(health.current)

    def test_generic_price_error_without_depth_stack_is_not_attributed_to_depth(self):
        from generic_collector.runtime import safe_exception
        value=safe_exception(ValueError('Broker price loses instrument precision'),'adapter')
        assert value['chain'][0]['reason']=='instrument_price_precision'

    def test_adapter_error_code_is_bounded_and_independent_of_adapter_class(self):
        from generic_collector.runtime import safe_exception
        for name in('MT5GatewayError','AnyBrokerError'):
            error=type(name,(RuntimeError,),{})
            assert safe_exception(error('BUSY','private detail'),'data_output')['chain'][0]['reason']=='busy'
            assert safe_exception(error('bad code','private detail'),'data_output')['chain'][0]['reason'] is None

if __name__=='__main__':unittest.main()
