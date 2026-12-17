import unittest,hashlib
from bronzeqa.qa007_gate import gate,Decision,CHECKS
def h(x):return hashlib.sha256(x.encode()).hexdigest()
controls={key:h(key) for key in CHECKS}
def rows(n,v,other='UNVERIFIED'):
    return [Decision(str(i),'VERIFIED' if i<v else other,h(str(i)),'' if i<v else 'issue'+str(i)) for i in range(n)]
def g(n,rs,proof=h('P'),ctrl=controls,exc=None):
    return gate(None if n is None else map(str,range(n)),rs,ctrl,exclusions=exc,population_proof=proof)
class GateTest(unittest.TestCase):
    def test_exact(self):self.assertEqual(g(100,rows(100,99))['decision'],'HOLD')
    def test_fraction(self):
        r=g(101,rows(101,100,'CONFLICT'))
        self.assertEqual(r['decision'],'PASS_WITH_EXCEPTIONS')
        self.assertEqual(len(r['admit']),100)
        self.assertNotIn('100',r['admit'])
        self.assertFalse(r['raw_authorized'])
    def test_missing(self):self.assertEqual(g(100,rows(100,99,'MISSING'))['verified_ratio'],'99/100')
    def test_no_ticket(self):self.assertEqual(g(1000,rows(999,999))['reason'],'CREATE_MISSING_ISSUES')
    def test_unknown(self):self.assertIsNone(g(None,[])['verified_ratio'])
    def test_empty(self):self.assertEqual(g(0,[])['decision'],'HOLD')
    def test_na(self):self.assertEqual(g(1,[],exc={'0':h('official')})['decision'],'NOT_APPLICABLE')
    def test_exclusion(self):self.assertEqual(g(2,rows(1,1),exc={'1':'unproved'})['decision'],'HOLD')
    def test_duplicate(self):self.assertEqual(g(1,rows(1,1)*2)['decision'],'HOLD')
    def test_extra(self):self.assertEqual(g(1,rows(2,2))['decision'],'HOLD')
    def test_failed_control(self):self.assertEqual(g(1,rows(1,1),ctrl={})['decision'],'HOLD')
    def test_no_proof(self):self.assertEqual(g(1,rows(1,1),proof='')['decision'],'HOLD')
    def test_false_pass(self):self.assertEqual(g(1,[Decision('0','VERIFIED',h('s'),'open')])['decision'],'HOLD')
    def test_success(self):self.assertEqual(g(2,rows(2,2))['decision'],'VERIFIED_SCOPE')
    def test_demo(self):self.assertEqual(g(1983,rows(1983,1958))['remaining_budget'],-6)
    def test_fractional_display(self):self.assertEqual(g(10001,rows(10001,9901))['decision'],'PASS_WITH_EXCEPTIONS')
if __name__=='__main__':unittest.main()
