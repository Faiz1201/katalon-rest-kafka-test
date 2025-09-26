import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import com.kms.katalon.core.testobject.TestObjectProperty
import com.kms.katalon.core.testobject.ConditionType

def obj = findTestObject('Object Repository/Create User', [('name'): 'Faizal',('job') : 'QA'])

obj.setRestUrl('https://reqres.in/api/users')

def headers = (obj.getHttpHeaderProperties() ?: [])
headers = headers.findAll { !it.getName().equalsIgnoreCase('Authorization') }
headers.add(new TestObjectProperty('Content-Type', ConditionType.EQUALS, 'application/json'))
headers.add(new TestObjectProperty('Accept',       ConditionType.EQUALS, 'application/json'))
obj.setHttpHeaderProperties(headers)

def resp = WS.sendRequest(obj)
println "Status: ${resp.getStatusCode()}\nBody:\n${resp.getResponseBodyContent()}"

WS.verifyResponseStatusCode(resp, 201)
assert WS.getElementPropertyValue(resp, 'id') != null
def createdAt = WS.getElementPropertyValue(resp, 'createdAt') as String
assert createdAt && createdAt.trim()
WS.verifyElementPropertyValue(resp, 'name', 'Faizal')
WS.verifyElementPropertyValue(resp, 'job',  'QA')
