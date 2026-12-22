import os
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

from scripts import spark_cdc


class SparkCdcLocalDependencyTests(unittest.TestCase):
    def test_session_fails_before_spark_import_when_local_connector_is_missing(self):
        with patch.dict(os.environ, {'SPARK_KAFKA_CONNECTOR_JAR': ''}):
            with self.assertRaisesRegex(
                    RuntimeError, 'spark_kafka_connector_jar_not_available_locally'):
                spark_cdc.session()

    def test_session_uses_only_existing_local_connector_jar(self):
        calls = []

        class Builder:
            def master(self, value):
                calls.append(('master', value))
                return self

            def appName(self, value):
                calls.append(('appName', value))
                return self

            def config(self, key, value):
                calls.append((key, value))
                return self

            def getOrCreate(self):
                return 'synthetic-spark-session'

        pyspark = ModuleType('pyspark')
        pyspark.__path__ = []
        sql = ModuleType('pyspark.sql')
        sql.SparkSession = type('SparkSession', (), {'builder': Builder()})
        with tempfile.TemporaryDirectory() as directory:
            jar = Path(directory) / 'spark-sql-kafka-connector.jar'
            with zipfile.ZipFile(jar, 'w') as archive:
                archive.writestr('META-INF/MANIFEST.MF', 'Manifest-Version: 1.0\n')
            with patch.dict(sys.modules, {'pyspark': pyspark, 'pyspark.sql': sql}), \
                    patch.dict(os.environ, {'SPARK_KAFKA_CONNECTOR_JAR': str(jar)}):
                result = spark_cdc.session()

        self.assertEqual(result, 'synthetic-spark-session')
        config = {key: value for key, value in calls if key.startswith('spark.')}
        self.assertEqual(config['spark.jars'], str(jar.resolve()))
        self.assertNotIn('spark.jars.packages', config)
        self.assertNotIn('spark.jars.repositories', config)


if __name__ == '__main__':
    unittest.main()
