import unittest

from scripts.cdc_consumer import _validate_entity, normalize_booking_image


class BookingImageTests(unittest.TestCase):
    def setUp(self):
        self.source = dict(connector='postgresql', schema='public', table='booking_events')
        self.row = dict(event_id='e', booking_id='b', event_type='paid', amount_cents=20,
                        event_time='2026-01-01T00:00:00Z', updated_at='2026-01-02T00:00:00Z')

    def test_source_versions_keep_raw(self):
        for currency in ({}, {'currency_code': 'EUR'}):
            raw = {**self.row, **currency}
            image = normalize_booking_image({'source': self.source}, raw)
            self.assertEqual(raw, {**self.row, **currency})
            self.assertNotIn('updated_at', image)
            self.assertEqual(image.get('schema_version', 1), 2 if currency else 1)
            self.assertIsNone(_validate_entity(image))

    def test_other_envelopes_and_unknown_versions_still_rejected(self):
        for key in self.source:
            payload = {'source': {**self.source, key: 'unknown'}}
            self.assertIsNotNone(_validate_entity(normalize_booking_image(payload, self.row)))
        for extra in ({'schema_version': 3}, {'extra': 0}, {'schema_version': 1}):
            row = dict(self.row, currency_code='EUR', **extra)
            self.assertIsNotNone(_validate_entity(normalize_booking_image({'source': self.source}, row)))
