"""Casos de borde de las reglas de normalización (no requieren Spark).
    python -m unittest discover -s tests -v
"""
import os, sys, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import reglas


class TestNormalizarBordes(unittest.TestCase):
    def test_la_normalizacion_es_idempotente(self):
        for v in ("  San   Martín ", "Ñandú", "ÁÉÍÓÚ", "Huánuco"):
            una_vez = reglas.normalizar_texto(v)
            self.assertEqual(reglas.normalizar_texto(una_vez), una_vez, v)

    def test_enie_y_dieresis(self):
        self.assertEqual(reglas.normalizar_texto("Ñandú"), "NANDU")
        self.assertEqual(reglas.normalizar_texto("Pingüino"), "PINGUINO")


class TestDepartamentoBordes(unittest.TestCase):
    def test_lima_y_callao_se_unifican(self):
        for v in ("Lima", "CALLAO", "Lima y Callao", "  callao "):
            self.assertEqual(reglas.departamento(v), "LIMA Y CALLAO", v)

    def test_guion_y_nulo_no_tienen_departamento(self):
        self.assertIsNone(reglas.departamento("-"))
        self.assertIsNone(reglas.departamento(None))


class TestEstadoYMateriaBordes(unittest.TestCase):
    def test_estado_conocido_en_cualquier_formato(self):
        self.assertEqual(reglas.estado(" Sustraídos "), "SUSTRAIDO")
        self.assertEqual(reglas.estado("recuperados"), "RECUPERADO")
        self.assertEqual(reglas.estado("PERDIDOS"), "PERDIDO")

    def test_estado_desconocido_es_nulo(self):
        self.assertIsNone(reglas.estado("ROBADOS"))
        self.assertIsNone(reglas.estado(None))

    def test_materia_toma_la_primera_de_varias(self):
        self.assertEqual(reglas.materia("Falta de servicio | Facturación"), "FALTA DE SERVICIO")

    def test_materia_sin_valor(self):
        self.assertIsNone(reglas.materia("-"))
        self.assertIsNone(reglas.materia(None))


class TestOperadoraBordes(unittest.TestCase):
    def test_telefonica_e_integratel_son_la_misma_marca(self):
        self.assertEqual(reglas.operadora("Telefónica del Perú S.A.A."), reglas.operadora("Integratel Perú S.A.A."))

    def test_otras_empresas_van_a_omv(self):
        self.assertEqual(reglas.operadora("Americatel Perú S.A.C."), "OMV_OTROS")


if __name__ == "__main__":
    unittest.main()
