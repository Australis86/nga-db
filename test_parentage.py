"""Offline tests for formatting RHS parent names for the NGA database."""

import unittest

from nga.NGA import formatParentage


class TestParentage(unittest.TestCase):
	"""Check the names and separator in a formatted parentage formula."""

	def testHybridSymbols(self):
		"""Replace both parent markers without changing the cross separator."""
		data = {
			'pod_parent': ('Pleione', '× example'),
			'pollen_parent': ('Pleione', '×sample')
		}
		result = formatParentage('Pleione', data)
		self.assertEqual(result['formula'], 'Pleione x example X Pleione xsample')

	def testOrdinaryNames(self):
		"""Keep mixed-case names and existing lowercase markers intact."""
		data = {
			'pod_parent': ('Pleione', 'Example'),
			'pollen_parent': ('Pleione', 'x sample')
		}
		result = formatParentage('Pleione', data)
		self.assertEqual(result['formula'], 'Example X Pleione x sample')
