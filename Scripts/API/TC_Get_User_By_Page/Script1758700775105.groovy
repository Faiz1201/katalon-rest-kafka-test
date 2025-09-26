import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS

def obj = findTestObject('Object Repository/Get User')
obj.setRestUrl('https://reqres.in/api/users?page=2')

def resp = WS.sendRequest(obj)
WS.verifyResponseStatusCode(resp, 200)
