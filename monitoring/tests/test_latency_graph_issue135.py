
import sys,types,json,contextlib,io,datetime,unittest,hashlib,difflib
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
sources={"candidate":(ROOT/"latency_graph.py").read_text()}
def module(src):
 cmr=types.ModuleType("cmr");cmr.GranuleQuery=type("GranuleQuery",(),{});cmr.CMR_UAT="uat"
 matplotlib=types.ModuleType("matplotlib");matplotlib.pyplot=types.ModuleType("matplotlib.pyplot")
 ns={"__name__":"latency_graph"}
 with patch.dict(sys.modules,{"cmr":cmr,"matplotlib":matplotlib,"matplotlib.pyplot":matplotlib.pyplot}):
  exec(compile(src,"monitoring/latency_graph.py","exec"),ns)
 return ns
A='OPERA_L2_RTC-S1_T018-038556-IW3_20250505T233312Z_20250506T114007Z_S1A_30_v1.0'
B='OPERA_L2_RTC-S1_T018-038572-IW1_20250505T233354Z_20250506T204752Z_S1A_30_v1.0'
H='HLS.L30.T41WPU.2025121T071630.v2.0'
S1='S1A_IW_SLC__1SDV_20250408T191358_20250408T191425_058669_0743B7_0ADC'
S2='S1A_IW_SLC__1SDV_20250506T143226_20250506T143253_059075_075429_E267'
REV='2025-05-10T00:00:00Z'
def batch(items):return [json.dumps({'hits':len(items),'items':items})]
def inp(id,rev,temp):
 return {'meta':{'native-id':id,'revision-date':rev},'umm':{'TemporalExtent':{'RangeDateTime':{'EndingDateTime':temp}}}}
def out(prod,inputs,id='1',rev=REV):
 return {'meta':{'native-id':'OPERA_L3_'+prod+'_T'+id+'_20250505T000000Z_20250510T000000Z_30_v1.0','revision-date':rev},'umm':{'InputGranules':inputs}}
a=inp(A,'2025-05-09T00:00:00Z','2025-05-05T23:33:12Z')
b=inp(B,'2025-05-07T00:00:00Z','2025-05-05T23:33:54Z')
def run(ns,outputs,inputs,collection='OPERA_L3_DSWX-S1_V1',limit=False):
 ns['get_output_products']= lambda *a,**kw:batch(outputs)
 ranges=[]
 def get_inputs(begin,end,prod):
  ranges.append((begin,end,prod))
  return batch(inputs)
 ns['cmr_input_search']=get_inputs
 with contextlib.redirect_stdout(io.StringIO()):
  res,ptype=ns['get_prod_time_taken'](collection,None,None,7,limit)
 return res,ranges
class Tests(unittest.TestCase):
 def setUp(self):self.ns=module(sources['candidate'])
 def test_wrong_revision(self):
  r,range_=run(self.ns,[out('DSWx-S1',[A+'.h5',B+'.h5'])],[a,b])
  self.assertEqual(r['output_inp_revision_diff'],[1.0]);self.assertEqual(range_,[('20250505T233312Z','20250505T233354Z','DSWx-S1')])
  self.assertAlmostEqual(r['output_inp_temporal_diff'][0],r['inp_revision_inp_temporal_diff'][0]+1.0)
 def test_duplicates_bands_ancillaries(self):
  r,_=run(self.ns,[out('DSWx-S1',['DEM.tif',A+'_VH.tif',A+'_VV.tif',B+'_mask.tif',B+'.h5'])],[a,b])
  self.assertEqual(r['output_inp_revision_diff'],[1.0])
 def test_two_outputs(self):
  r,_=run(self.ns,[out('DSWx-S1',[A+'.h5',B+'.h5'],'1'),out('DSWx-S1',[B+'.h5'],'2')],[a,b])
  self.assertEqual(r['output_inp_revision_diff'],[1.0,3.0])
 def test_missing_metadata(self):
  r,_=run(self.ns,[out('DSWx-S1',[A+'.h5',B+'.h5'])],[b])
  self.assertEqual(r['output_inp_revision_diff'],[])
 def test_hls_single(self):
  h=inp(H,'2025-05-08T00:00:00Z','2025-05-01T07:16:30Z')
  r,range_=run(self.ns,[out('DSWx-HLS',[H+'.B02.tif',H+'.B03.tif','DEM.tif'])],[h],collection='OPERA_L3_DSWX-HLS_V1')
  self.assertEqual(r['output_inp_revision_diff'],[2.0]);self.assertEqual(range_,[('2025121T071630','2025121T071630','DSWx-HLS')])
 def test_slc(self):
  x=inp(S1+'-SLC','2025-05-09T00:00:00Z','2025-04-08T19:14:25Z')
  y=inp(S2+'-SLC','2025-05-07T00:00:00Z','2025-05-06T14:32:53Z')
  for typ in ['CSLC-S1','RTC-S1']:
   r,range_=run(self.ns,[out(typ,[S1,S2])],[x,y],collection='OPERA_L2_'+typ+'_V1')
   self.assertEqual(r['output_inp_revision_diff'],[1.0]);self.assertEqual(range_,[('20250408T191358','20250506T143253',typ)])
 def test_revised_duplicates_order_independent(self):
  old=inp(A,'2025-05-06T00:00:00Z','2025-05-05T23:33:12Z')
  for inputs in ([a,old,b],[b,old,a]):
   r,_=run(self.ns,[out('DSWx-S1',[A+'.h5',B+'.h5'])],inputs)
   self.assertEqual(r['output_inp_revision_diff'],[1.0])
 def test_outlier_filter(self):
  r,_=run(self.ns,[out('DSWx-S1',[A+'.h5'],rev='2025-05-16T00:00:00Z')],[a],limit=True)
  self.assertEqual(r['output_inp_revision_diff'],[])
 def test_malformed_science_input(self):
  r,range_=run(self.ns,[out('DSWx-S1',[A+'.h5','OPERA_L2_RTC-S1_malformed'])],[a])
  self.assertEqual(r,{});self.assertEqual(range_,[])
 def test_zero_and_negative_tracking(self):
  c=inp(A,REV,REV)
  r,_=run(self.ns,[out('DSWx-S1',[A+'.h5'])],[c])
  self.assertEqual(r['output_inp_revision_diff'],[0.0])
  c=inp(A,'2025-05-11T00:00:00Z',REV)
  r,_=run(self.ns,[out('DSWx-S1',[A+'.h5'])],[c])
  self.assertEqual(r['output_inp_revision_diff'],[-1.0])
class AdversarialTests(unittest.TestCase):
 def setUp(self):self.ns=module(sources['candidate'])
 def verify_bad_output(self, output):
  with self.assertLogs(level='WARNING') as logs:
   r,ranges=run(self.ns,[output],[a,b])
  self.assertEqual(r,{});self.assertEqual(ranges,[])
  self.assertTrue(any('skipping latency' in x for x in logs.output))
 def test_missing_null_mapping_input_granules(self):
  for val in (None,{},'not a list',[]):
   with self.subTest(val=val): self.verify_bad_output(out('DSWx-S1',val))
  o=out('DSWx-S1',[]);del o['umm']['InputGranules'];self.verify_bad_output(o)
 def test_null_reference_rejected(self):
  self.verify_bad_output(out('DSWx-S1',[A+'.h5',None]))
 def test_malformed_output_timestamp(self):
  for val in ('bad','2025-05-10T00:00:00',None,'2025-02-30T00:00:00Z'):
   with self.subTest(val=val): self.verify_bad_output(out('DSWx-S1',[A+'.h5'],rev=val))
 def test_malformed_duplicate_quarantined(self):
  invalid=inp(A,'2025-05-09T01:00:00','2025-05-05T23:33:12Z')
  for rows in ([a,invalid,b],[invalid,b,a]):
   with self.assertLogs(level='WARNING') as logs:
    r,_=run(self.ns,[out('DSWx-S1',[A+'.h5',B+'.h5'])],rows)
   self.assertEqual(r['output_inp_revision_diff'],[])
   self.assertTrue(any('Malformed metadata' in x for x in logs.output))
 def test_offsets_fractional_and_utc_ordering(self):
  x=inp(A,'2025-05-09T02:00:00.250+02:00','2025-05-05T23:33:12+00:00')
  y=inp(B,'2025-05-08T23:59:59.999Z','2025-05-05T23:33:54Z')
  r,_=run(self.ns,[out('DSWx-S1',[A+'.h5',B+'.h5'],rev='2025-05-10T01:00:00.500+01:00')],[y,x])
  self.assertAlmostEqual(r['output_inp_revision_diff'][0],1+0.25/86400,places=12)
 def test_later_revision_diagnostic_not_silent_or_clipped(self):
  x=inp(A,'2025-05-11T00:00:00Z',REV)
  with self.assertLogs(level='WARNING') as logs:
   r,_=run(self.ns,[out('DSWx-S1',[A+'.h5'])],[x])
  self.assertEqual(r['output_inp_revision_diff'],[-1.0])
  self.assertTrue(any('later revisions may postdate output' in x for x in logs.output))
 def test_unidentified_input_record(self):
  with self.assertLogs(level='WARNING') as logs:
   r,_=run(self.ns,[out('DSWx-S1',[A+'.h5'])],[a,None])
  self.assertEqual(r['output_inp_revision_diff'],[])
  self.assertTrue(any('unidentified' in x for x in logs.output))
 def test_same_revision_conflict_order_independent(self):
  x=inp(A,'2025-05-09T00:00:00+00:00','2025-05-06T00:00:00Z')
  for rows in ([a,x],[x,a]):
   with self.assertLogs(level='WARNING'):
    r,_=run(self.ns,[out('DSWx-S1',[A+'.h5'])],rows)
   self.assertEqual(r['output_inp_revision_diff'],[])
 def test_invalid_embedded_time(self):
  self.verify_bad_output(out('DSWx-S1',[A.replace('20250505T233312Z','20250230T233312Z')+'.h5']))
 def test_partial_bad_outputs_keeps_valid(self):
  with self.assertLogs(level='WARNING'):
   r,_=run(self.ns,[out('DSWx-S1',None),out('DSWx-S1',[A+'.h5'],'2')],[a])
  self.assertEqual(r['output_inp_revision_diff'],[1.0])
 def test_invalid_cmr_envelope_fails_explicitly(self):
  self.ns['get_output_products']=lambda *a,**kw:['{"hits": 1, "items":null}']
  with self.assertRaisesRegex(ValueError,'malformed CMR response'):
   self.ns['get_prod_time_taken']('OPERA_L3_DSWX-S1_V1',None,None,7)
 def test_outlier_diagnostic(self):
  with self.assertLogs(level='WARNING') as logs:
   r,_=run(self.ns,[out('DSWx-S1',[A+'.h5'],rev='2025-05-16T00:00:00Z')],[a],limit=True)
  self.assertEqual(r['output_inp_revision_diff'],[])
  self.assertTrue(any('existing 5-day limit' in x for x in logs.output))
class PropertyTests(unittest.TestCase):
 def test_seeded_independent_latest_revision_oracle(self):
  import random
  rng=random.Random(135)
  epoch=datetime.datetime(2025,5,10,tzinfo=datetime.timezone.utc)
  for trial in range(200):
   ns=module(sources['candidate'])
   known={}
   ids=[A,B]
   rows=[]
   for native in ids:
    sensing=epoch-datetime.timedelta(days=4,hours=rng.randrange(12))
    for version in range(3):
     revision=epoch-datetime.timedelta(days=rng.randrange(1,4),seconds=rng.randrange(86400),microseconds=rng.randrange(1000000))
     offset=datetime.timezone(datetime.timedelta(hours=rng.choice([-7,-2,0,3,5])))
     rows.append(inp(native,revision.astimezone(offset).isoformat(),sensing.astimezone(offset).isoformat()))
     if native not in known or revision>known[native][0]:known[native]=(revision,sensing)
   output=out('DSWx-S1',[A+'_VH.tif',B+'_mask.tif',A+'.h5'],rev=epoch.isoformat())
   rng.shuffle(rows)
   selected=max(ids,key=lambda native:(known[native][0],native))
   rev,sensing=known[selected]
   actual,_=run(ns,[output],rows)
   expected=((epoch-rev).total_seconds()/86400,(epoch-sensing).total_seconds()/86400,(rev-sensing).total_seconds()/86400)
   for observed,expect in zip(actual.values(),expected):
    self.assertEqual(len(observed),1);self.assertAlmostEqual(observed[0],expect,places=12)
   self.assertAlmostEqual(actual['output_inp_revision_diff'][0]+actual['inp_revision_inp_temporal_diff'][0],actual['output_inp_temporal_diff'][0],places=12)
   rows.reverse()
   reversed_actual,_=run(ns,[output],rows)
   self.assertEqual(actual,reversed_actual)
class LatestDuplicateTests(unittest.TestCase):
 def test_all_six_older_conflict_permutations(self):
  import itertools
  old1=inp(A,'2025-05-07T00:00:00Z','2025-05-05T23:33:12Z')
  old2=inp(A,'2025-05-07T00:00:00Z','2025-05-05T23:33:13Z')
  for rows in itertools.permutations([old1,old2,a]):
   with self.subTest(rows=rows):
    r,_=run(module(sources['candidate']),[out('DSWx-S1',[A+'.h5'])],rows)
    self.assertEqual(r['output_inp_revision_diff'],[1.0])
 def test_all_six_latest_conflict_permutations(self):
  import itertools
  old=inp(A,'2025-05-07T00:00:00Z','2025-05-05T23:33:12Z')
  newest_other=inp(A,'2025-05-09T00:00:00Z','2025-05-05T23:33:13Z')
  for rows in itertools.permutations([old,a,newest_other]):
   with self.assertLogs(level='WARNING') as logs:
    r,_=run(module(sources['candidate']),[out('DSWx-S1',[A+'.h5'])],rows)
   self.assertEqual(r['output_inp_revision_diff'],[])
   self.assertTrue(any('Conflicting latest-revision' in x for x in logs.output))
 def test_malformed_revision_stays_quarantined_all_six_orders(self):
  import itertools
  old=inp(A,'2025-05-07T00:00:00Z','2025-05-05T23:33:12Z')
  unknown=inp(A,'not a timestamp','2025-05-05T23:33:12Z')
  for rows in itertools.permutations([old,a,unknown]):
   with self.assertLogs(level='WARNING'):
    r,_=run(module(sources['candidate']),[out('DSWx-S1',[A+'.h5'])],rows)
   self.assertEqual(r['output_inp_revision_diff'],[])
 def test_randomized_duplicate_conflicts_against_set_oracle(self):
  import random
  rng=random.Random(1354)
  epoch=datetime.datetime(2025,5,10,tzinfo=datetime.timezone.utc)
  for trial in range(120):
   rows=[]; valid=[]
   for j in range(rng.randrange(4,12)):
    day=rng.randrange(1,4)
    revision=epoch-datetime.timedelta(days=day)
    sensing=epoch-datetime.timedelta(days=5,seconds=rng.randrange(0,3))
    valid.append((revision,sensing))
    rows.append(inp(A,revision.isoformat(),sensing.isoformat()))
   latest=max(rev for rev,_ in valid)
   latest_times={sensing for rev,sensing in valid if rev==latest}
   for _ in range(4):
    rng.shuffle(rows)
    if len(latest_times)>1:
     with self.assertLogs(level='WARNING'):
      r,_=run(module(sources['candidate']),[out('DSWx-S1',[A+'.h5'])],rows)
     self.assertEqual(r['output_inp_revision_diff'],[])
    else:
     r,_=run(module(sources['candidate']),[out('DSWx-S1',[A+'.h5'])],rows)
     sensing=next(iter(latest_times))
     expected=((epoch-latest).total_seconds()/86400,(epoch-sensing).total_seconds()/86400,(latest-sensing).total_seconds()/86400)
     for observed,expect in zip(r.values(),expected):self.assertEqual(observed,[expect])
if __name__ == '__main__':
 result=unittest.TextTestRunner(verbosity=2).run(unittest.TestSuite([unittest.defaultTestLoader.loadTestsFromTestCase(Tests),unittest.defaultTestLoader.loadTestsFromTestCase(AdversarialTests),unittest.defaultTestLoader.loadTestsFromTestCase(PropertyTests),unittest.defaultTestLoader.loadTestsFromTestCase(LatestDuplicateTests)]))
 print("PASS?",result.wasSuccessful(),"tests",result.testsRun)
 print("candidate_sha256",hashlib.sha256(sources["candidate"].encode()).hexdigest())
 sys.exit(not result.wasSuccessful())
