package net.plumbing.msgbus.controller;

//import com.google.common.collect.ImmutableMap;
import net.plumbing.msgbus.common.json.JSONException;
import net.plumbing.msgbus.common.json.JSONObject;
import net.plumbing.msgbus.common.json.XML;
import net.plumbing.msgbus.model.*;
import net.plumbing.msgbus.threads.ExtSystemDataConnection;
import net.plumbing.msgbus.threads.PerformQueueMessages4Send;
import net.plumbing.msgbus.threads.TheadDataAccess;
import net.plumbing.msgbus.threads.utils.*;
import net.sf.saxon.s9api.SaxonApiException;
import org.apache.commons.lang3.StringUtils;

import org.slf4j.Logger;
import net.plumbing.msgbus.common.ApplicationProperties;
import net.plumbing.msgbus.common.XMLchars;
import net.plumbing.msgbus.common.sStackTrace;
import net.plumbing.msgbus.mq.PerformTextMessageJMSQueue;
import net.plumbing.msgbus.mq.StoreMQpooledConnectionFactory;

import java.net.Authenticator;
import java.net.http.HttpClient;
import java.sql.SQLException;
import java.time.Duration;
//import java.util.HashMap;
//import java.util.concurrent.TimeUnit;
//import java.io.IOException;
import jakarta.jms.JMSException;
import javax.net.ssl.SSLContext;

import net.plumbing.msgbus.threads.utils.MessageHttpSend;

import net.plumbing.msgbus.threads.utils.MessageUtils;


public class PerformInputMessages {

    //private DefaultHttpClient client=null;
    //private CloseableHttpClient httpClient=null;
    // private ThreadSafeClientConnManager ExternalConnectionManager;
    // private String ConvXMLuseXSLTerr = "";
    //  org.apache.http.impl.conn.tsccm.ThreadSafeClientConnManager;

  //  public void setExternalConnectionManager( ThreadSafeClientConnManager externalConnectionManager ) {
  //      this.ExternalConnectionManager = externalConnectionManager;
  //  }

    // private Security endpointProperties;

    public  long performMessage(MessageDetails Message, MessageQueueVO messageQueueVO, TheadDataAccess theadDataAccess,  StringBuilder ConvXMLuseXSLTerr, boolean isInterfaceDebugged, Logger MessageReceive_Log) {
        // 1. Получаем шаблон обработки для MessageQueueVO
        String SubSys_Cod = messageQueueVO.getSubSys_Cod();
        int MsgDirection_Id = messageQueueVO.getMsgDirection_Id();
        int Operation_Id = messageQueueVO.getOperation_Id();
        Long Queue_Id = messageQueueVO.getQueue_Id();
        Long Link_Queue_Id = null;
        String Queue_Direction = messageQueueVO.getQueue_Direction();

        int Function_Result = 0;
        //MessageReceive_Log.info(Queue_Direction + " [" + Queue_Id + "] ищем Шаблон под операцию (" + Operation_Id + "), с учетом системы приёмника MsgDirection_Id=" + MsgDirection_Id + ", SubSys_Cod =" + SubSys_Cod);

        // ищем Шаблон под операцию, с учетом системы приёмника MessageRepositoryHelper.look4MessageTemplateVO_2_Perform
        int Template_Id = MessageRepositoryHelper.look4MessageTemplateVO_2_Perform(Queue_Id, Operation_Id, MsgDirection_Id, SubSys_Cod, MessageReceive_Log);
        MessageReceive_Log.info("[{}] `{}` look4MessageTemplateVO_2_Perform Шаблон под операцию ({}), с учетом системы приёмника MsgDirection_Id={}, SubSys_Cod ={} : вернул Template_Id={}", Queue_Id, Queue_Direction, Operation_Id, MsgDirection_Id, SubSys_Cod, Template_Id);

        //MessageReceive_Log.info(Queue_Direction + " [" + Queue_Id + "]  Шаблон под операцию =" + Template_Id);

        if ( Template_Id < 0 ) {
            String pMessage_Reason = "Не нашли шаблон обработки сообщения тип=" + Operation_Id + ", для комбинации: Идентификатор системы[" + MsgDirection_Id + "] Код подсистемы[" + SubSys_Cod + "]";
            theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, pMessage_Reason,
                    3101, MessageReceive_Log);
            Message.MsgReason.append("[").append(Queue_Id).append("] "); Message.MsgReason.append( pMessage_Reason);
            return -15L;
        }

        int messageTypeVO_Key = MessageRepositoryHelper.look4MessageTypeVO_2_Perform(Operation_Id, MessageReceive_Log);
        if ( messageTypeVO_Key < 0 ) {
            MessageReceive_Log.error("[{}] MessageRepositoryHelper.look4MessageTypeVO_2_Perform: Не нашли тип сообщения для Operation_Id=[{}]", Queue_Id, Operation_Id);
            theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Не нашли тип сообщения для Operation_Id=[" + Operation_Id + "]", 3102, MessageReceive_Log);
            return -17L;
        }

        Message.MessageTemplate4Perform = new MessageTemplate4Perform(MessageTemplate.AllMessageTemplate.get(Template_Id),
                Queue_Id,
                MessageReceive_Log
        );
        if ( !isInterfaceDebugged) {  // На интерфейсе Debug == off, но на конкретном потоке он может быть включен 
            if (( Message.MessageTemplate4Perform.getIsDebugged() ) // Debug == on на конкретном потоке
                && (Message.ROWID_QUEUElog == null ) // записи входящего события в журнал не было
              )
                Message.ROWID_QUEUElog = theadDataAccess.doINSERT_QUEUElog( Queue_Id , Message.XML_MsgInput, MessageReceive_Log );
        }

        if ( Message.MessageTemplate4Perform.getIsDebugged() )
            MessageReceive_Log.info("[{}] MessageTemplate4Perform[{}", Queue_Id, Message.MessageTemplate4Perform.printMessageTemplate4Perform());
        boolean is_NoConfirmation = // Признак на типе сообщения, что Confirmation формируется в памяти, messageDetails.XML_MsgConfirmation
                MessageRepositoryHelper.isNoConfirmation4MessageTypeURL_SOAP_Ack_2_Operation(messageQueueVO.getOperation_Id(), MessageReceive_Log);
        if ( Message.MessageTemplate4Perform.getIsDebugged() )
            MessageReceive_Log.info("[{}] признак `NoConfirmation` для операции {} is {}", Queue_Id, messageQueueVO.getOperation_Id(), is_NoConfirmation);
        boolean is_NoWait4Sender = // Признак на типе сообщения, что несмотря на наличие связанного сообщения, обработка Sender-ом будет асинхронная и ждать не нужно!
                MessageRepositoryHelper.isNoWaitSender4MessageTypeURL_SOAP_Ack_2_Operation(Queue_Id, messageQueueVO.getOperation_Id(), MessageReceive_Log);
        if ( Message.MessageTemplate4Perform.getIsDebugged() )
            MessageReceive_Log.info("[{}] признак `NoWait4Sender` для операции {} is {}", Queue_Id, messageQueueVO.getOperation_Id(), is_NoWait4Sender);

        switch (Queue_Direction){
            case XMLchars.DirectNEWIN:

                if ( Message.MessageTemplate4Perform.getMessageXSD() != null )
                { boolean is_Message_OUT_Valid =
                    XMLutils.TestXMLByXSD( Queue_Id,  Message.XML_Request_Method.toString(), Message.MessageTemplate4Perform.getMessageXSD(), Message.MsgReason, MessageReceive_Log );
                    if ( ! is_Message_OUT_Valid ) {
                        MessageReceive_Log.error("[{}] validateXMLSchema: message ({}) is not valid for XSD {}", Queue_Id, Message.XML_Request_Method.toString(), Message.MessageTemplate4Perform.getMessageXSD());

                        theadDataAccess.doUPDATE_MessageQueue_Temp2ErrIN(Queue_Id,
                                messageQueueVO.getOperation_Id(),
                                messageQueueVO.getMsgDirection_Id(), messageQueueVO.getSubSys_Cod(),
                                messageQueueVO.getMsg_Type(), messageQueueVO.getMsg_Type_own(),
                                Message.MsgReason.toString(),
                                0L,
                                MessageReceive_Log);

                        MessageUtils.ProcessingIn2ErrorIN(  messageQueueVO,   Message,  theadDataAccess,
                                "validateXMLSchema: message " + Message.MsgReason.toString() + " XSD" + Message.MessageTemplate4Perform.getMessageXSD() ,
                                null ,  MessageReceive_Log);
                        // Считаем, что виноват клиент
                        return 13L;
                    }
                }

                // для запросов, на интерфейсе , не предполагающих формирование блока Confirmation в БД параметры зароса берутся из памяти,
                // их сохранение имеет смысл только для отладки в режиме Debug=on
                if ( ( !is_NoConfirmation ) ||  Message.MessageTemplate4Perform.getIsDebugged() )
                // сохраняем входящее - распарсенный по-строчно <Tag><VALUE>
                Function_Result = MessageUtils.SaveMessage4Input(
                         theadDataAccess,  Queue_Id,  Message,  messageQueueVO , MessageReceive_Log) ;
                else Function_Result =0;

                if( Function_Result < 0 ) {
                    MessageUtils.ProcessingIn2ErrorIN(  messageQueueVO, Message,  theadDataAccess,
                            "Не удалось сохранить содержимое сообщения в таблицу очереди:"  + " " + Message.XML_MsgClear.toString()  ,
                            null ,  MessageReceive_Log);
                    return -19L;
                }
                try {
                    if ( MessageUtils.ProcessingIn_setIN(messageQueueVO,  theadDataAccess, MessageReceive_Log) < 0 ) {
                        Message.MsgReason.append("Не удалось сохранить заголовок сообщения в таблицу очереди");
                        return -21L;
                    }
                }  catch (Exception e_setIN) {
                    MessageReceive_Log.error("Не удалось сохранить заголовок сообщения в таблицу очереди: ProcessingIn_setIN fault {}", e_setIN.getMessage());
                    System.err.println("ProcessingIn_setIN[" + Queue_Id + "] problem: "+ e_setIN.getMessage()); //e_setIN.printStackTrace();
                    MessageReceive_Log.error( "Не удалось сохранить заголовок сообщения в таблицу очереди:");
                    MessageUtils.ProcessingIn2ErrorIN(  messageQueueVO, Message,  theadDataAccess,
                            "Не удалось сохранить заголовок сообщения в таблицу очереди:"  + e_setIN.getMessage() + " " + Message.XML_MsgClear.toString()  ,
                            e_setIN ,  MessageReceive_Log);
                    return -23L;
                }

            case XMLchars.DirectIN:

                if ((Message.MessageTemplate4Perform.getPropExeMetodExecute() != null) &&
                    ( Message.MessageTemplate4Perform.getPropExeMetodExecute().equals(Message.MessageTemplate4Perform.JavaClassExeMetod) ) )
                { // 2.1) Это JDBC-обработчик, но может быть указан custom Java метод, см. PropJavaMethodName
                    //--------------------------------------------------
                    if (Message.MessageTemplate4Perform.getIsDebugged()) {
                        if  ( Message.MessageTemplate4Perform.getPropJavaMethodName() != null)
                            MessageReceive_Log.info("[{}] getPropJavaMethodName({})", Queue_Id, Message.MessageTemplate4Perform.getPropJavaMethodName());

                    }
                    if  ( Message.MessageTemplate4Perform.getPropJavaMethodName() != null)
                    // есть конкретный Java-обрабочик - PropJavaMethodName имя метода для кастомизации
                    { String JavaMethodName = Message.MessageTemplate4Perform.getPropJavaMethodName();
                        int resultSQL = 0;
                        if ( Message.MessageTemplate4Perform.getIsDebugged() )
                            MessageReceive_Log.info("[{}] try CustomJavaMethods for ({})", Queue_Id, JavaMethodName);
                        switch (JavaMethodName) {
                            case "GetConfig_Text_Template":
                               resultSQL = CustomJavaMethods.GetConfig_Text_Template(  messageQueueVO, Message, theadDataAccess, ApplicationProperties.HrmsSchema, MessageReceive_Log);
                               break;
                            case "GetConfig_Entry_Template":
                                resultSQL = CustomJavaMethods.GetConfig_Entrys_Template(  messageQueueVO, Message, theadDataAccess, ApplicationProperties.HrmsSchema, MessageReceive_Log);
                                break;
                            case "GetRequest_Confirmation4Message":
                                resultSQL = CustomJavaMethods.GetRequest_Confirmation4Message(  messageQueueVO, Message, theadDataAccess, MessageReceive_Log);
                                break;
                                //
                            case "GetRequest_Body4Message":
                                resultSQL = CustomJavaMethods.GetRequest_Body4Message(  messageQueueVO, Message, theadDataAccess, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                break;
                            case "GetDBConfigEntry":
                                resultSQL = CustomJavaMethods.GetDBConfigEntry(  messageQueueVO, Message, MessageReceive_Log);
                                break;

                            case "UserRequestExit_4_RestartApplication":
                                resultSQL = CustomJavaMethods.UserRequestExit(  messageQueueVO, Message, MessageReceive_Log);
                                break;

                            case "GetResponse4MessageQueueLog":
                                resultSQL = CustomJavaMethods.GetResponse4MessageQueueLog( messageQueueVO, Message, theadDataAccess, ApplicationProperties.HrmsSchema, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                break;

                            case "GetRequest4MessageQueueLog":
                                resultSQL = CustomJavaMethods.GetRequest4MessageQueueLog( messageQueueVO, Message, theadDataAccess, ApplicationProperties.HrmsSchema, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                break;
                            case "MessageTemplates_SaveConfig" :
                                resultSQL = CustomJavaMethods.MessageTemplates_SaveConfig(  messageQueueVO, Message, theadDataAccess, ApplicationProperties.HrmsSchema, MessageReceive_Log);
                                break;
                            case "SaveRequest4MessageQueue":
                                resultSQL = CustomJavaMethods.SaveRequest_4_MessageQueue(  messageQueueVO, Message, theadDataAccess, MessageReceive_Log);
                                break;

                            case "ReplaceConfirmation4MessageQueue":
                                resultSQL = CustomJavaMethods.ReplaceConfirmation_4_MessageQueue(  messageQueueVO, Message, theadDataAccess, MessageReceive_Log);
                                break;

                            case "GetRequest_TextLog4Message":
                                resultSQL = CustomJavaMethods.GetRequest_TextLog4Message( messageQueueVO, Message, theadDataAccess, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                break;
                            default:
                                Message.MsgReason.append(" попытка вызова незарегистрированного в системе Java метода:` ");
                                Message.MsgReason.append(JavaMethodName);
                                Message.MsgReason.append("`, проконсультируйтесь с разработчиками");
                                resultSQL = -1001;
                                break;
                        }
                        if (resultSQL != 0) {

                            MessageReceive_Log.error("[{}] Ошибка CustomJavaMethods:{}, {}", Queue_Id, resultSQL, Message.MsgReason.toString());
                            theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id,"Ошибка GetConfig_Text_Template: " + Message.MsgReason.toString(), 3232,
                                    MessageReceive_Log);
                            return -33L;
                        }
                        else
                        {if ( Message.MessageTemplate4Perform.getIsDebugged() )
                            MessageReceive_Log.info("[{}] Исполнение CustomJavaMethods.{} => {} : Message.MsgReason (`{}`)",
                                                        Queue_Id, JavaMethodName, resultSQL, Message.MsgReason.toString());
                        }
                        // Устанавливаеи признак завершения работы,  Message.XML_MsgResponse - результат отаботки
                        theadDataAccess.doUPDATE_MessageQueue_ExeIn2DelIN(Queue_Id, MessageReceive_Log );
                        // завершаемся - выходим с == 0
                        return 0L;
                    }
                    //----------------------------------------------------
                    if (( Message.MessageTemplate4Perform.getEnvelopeXSLTExt() != null ) &&
                        (!Message.MessageTemplate4Perform.getEnvelopeXSLTExt().isEmpty()) &&
                        ( Message.MessageTemplate4Perform.getPropJavaMethodName() == null))
                    { // 2) EnvelopeXSLTExt !! => JDBC-обработчик

                        if (Message.MessageTemplate4Perform.getIsDebugged()) {
                            MessageReceive_Log.info("[{}] Шаблон для SQL-XSLTExt-обработки({})", Queue_Id, Message.MessageTemplate4Perform.getEnvelopeXSLTExt());
                            if (Message.MessageTemplate4Perform.getIsExtSystemAccess()) {
                                MessageReceive_Log.info("[{}] Шаблон для SQL-XSLTExt-обработки использует пул кеннетов для внешней системы", Queue_Id);
                            }
                        }
                        String Passed_Envelope4XSLTExt = null;
                        try {
                            Passed_Envelope4XSLTExt = XMLutils.ConvXMLuseXSLT30(Queue_Id,
                                    // Message.XML_MsgClear.toString(),
                                    MessageUtils.PrepareEnvelope4XSLTExt(messageQueueVO, Message.XML_Request_Method, MessageReceive_Log), // Искусственный Envelope/Head/Body + XML_Request_Method
                                    Message.MessageTemplate4Perform.getEnvelopeXSLTExt_processor(), Message.MessageTemplate4Perform.getEnvelopeXSLTExt_xsltCompiler(), Message.MessageTemplate4Perform.getEnvelopeXSLTExt_xslt30Transformer(),
                                    Message.MessageTemplate4Perform.getEnvelopeXSLTExt(),  // через EnvelopeXSLTExt
                                    Message.MsgReason, // результат помещаем сюда
                                    ConvXMLuseXSLTerr,
                                    // XSLTErrorListener,
                                    MessageReceive_Log, Message.MessageTemplate4Perform.getIsDebugged());
                        } catch (SaxonApiException exception) {
                            MessageReceive_Log.error("{} [{}] XSLTExt-преобразователь запроса:{{}}", Queue_Direction, Queue_Id, Message.MessageTemplate4Perform.getEnvelopeXSLTExt());
                            theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для XSLTExt-обработки " + ConvXMLuseXSLTerr + " :" + Message.MessageTemplate4Perform.getEnvelopeXSLTExt(), 3229,
                                    MessageReceive_Log);
                            return -31L;
                        }
                        if (Passed_Envelope4XSLTExt.equals(XMLchars.EmptyXSLT_Result)) {
                            MessageReceive_Log.error("[{}] Шаблон для XSLTExt-обработки({})", Queue_Id, Message.MessageTemplate4Perform.getEnvelopeXSLTExt());
                            MessageReceive_Log.error("[{}] Envelope4XSLTExt:{}" , Queue_Id, ConvXMLuseXSLTerr);
                            MessageReceive_Log.error("[{}] Ошибка преобразования XSLT для XSLTExt-обработки {}", Queue_Id, Message.MsgReason.toString());
                            theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для XSLTExt-обработки " + ConvXMLuseXSLTerr + " :" + Message.MsgReason.toString(), 3231,
                                    MessageReceive_Log);
                            return -32L;

                        }
                        // проверяем, есть ли Java-обрабочик - конкретный метод, отличный от ExecuteSQLincludedXML, указанный в PropJavaMethodName
                        if ( Message.MessageTemplate4Perform.getPropJavaMethodName() == null) {   // специального класса нет -  используем XmlSQLStatement.ExecuteSQLincludedXML
                            if (Message.MessageTemplate4Perform.getIsDebugged())
                                MessageReceive_Log.info("[{}] try ExecuteSQLincludedXML ({})", Queue_Id, Passed_Envelope4XSLTExt);

                            int resultSQL;
                            if (Message.MessageTemplate4Perform.getIsExtSystemAccess()) {
                                ExtSystemDataConnection extSystemDataConnection = new ExtSystemDataConnection(Queue_Id, MessageReceive_Log);
                                if (extSystemDataConnection.ExtSystem_Connection == null) {
                                    Message.MsgReason.append("Ошибка на приёме сообщения - нет соединения с внешней базой данных (extSystemDataConnection return NULL), обратитесь к системному администратору !");
                                    return -33L;
                                }
                                resultSQL = XmlSQLStatement.ExecuteSQLincludedXML(theadDataAccess, true, extSystemDataConnection.ExtSystem_Connection,
                                        Passed_Envelope4XSLTExt, messageQueueVO, Message, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                try {
                                    extSystemDataConnection.ExtSystem_Connection.close();
                                } catch (SQLException e) {
                                    MessageReceive_Log.error("[{}] ExtSystem_Connection.close() fault {}", Queue_Id,e.getMessage());
                                }
                            } else {
                                     resultSQL = XmlSQLStatement.ExecuteSQLincludedXML(theadDataAccess, false, null, Passed_Envelope4XSLTExt, messageQueueVO, Message, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                    }
                            if (resultSQL != 0) {
                                MessageReceive_Log.error("[{}] Envelope4XSLTExt:{}", Queue_Id, ConvXMLuseXSLTerr);
                                MessageReceive_Log.error("[{}] Ошибка ExecuteSQLinXML:{}", Queue_Id, Message.MsgReason.toString());
                                theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка ExecuteSQLinXML: " + Message.MsgReason.toString(), 3231,
                                        MessageReceive_Log);
                                return -34L;
                            } else {
                                if (Message.MessageTemplate4Perform.getIsDebugged())
                                    MessageReceive_Log.info("[{}] Исполнение ExecuteSQLinXML:{}", Queue_Id, Message.MsgReason.toString());
                            }
                        }

                    }
                    else
                    {    // Нет Envelope4XSLTExt - надо орать!
                        MessageReceive_Log.error("[{}] В шаблоне для XSLTExt-обработки {} нет Envelope4XSLTExt", Queue_Id, Message.MessageTemplate4Perform.getTemplate_name());
                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id,
                                "В шаблоне для XSLTExt-обработки " + Message.MessageTemplate4Perform.getTemplate_name() + " нет Envelope4XSLTExt", 3233,
                                 MessageReceive_Log);
                        Message.MsgReason.append( "В шаблоне для XSLTExt-обработки " ).append( Message.MessageTemplate4Perform.getTemplate_name() ).append( " нет Envelope4XSLTExt");
                        return -35L;
                    }
                }

                MessageReceive_Log.warn("[{}] В шаблоне для синхронной обработки getIsDebugged={} getPropExeMetodExecute= {}",
                        Queue_Id, Message.MessageTemplate4Perform.getIsDebugged(), Message.MessageTemplate4Perform.getPropExeMetodExecute());
                if ( (Message.MessageTemplate4Perform.getPropExeMetodExecute() != null) &&
                        ( ( Message.MessageTemplate4Perform.getPropExeMetodExecute().equals(Message.MessageTemplate4Perform.WebRestExeMetod) ) ||
                          ( Message.MessageTemplate4Perform.getPropExeMetodExecute().equals(Message.MessageTemplate4Perform.WebJsonExeMetod) ) )
                   )
                { // 2.2) Это Rest-HttpGet-вызов
                    if (( Message.MessageTemplate4Perform.getPropHost() == null ) ||
                            ( Message.MessageTemplate4Perform.getPropUser() == null ) ||
                            ( Message.MessageTemplate4Perform.getPropPswd() == null ) ||
                            ( Message.MessageTemplate4Perform.getPropUrl()  == null ) )
                    {
                        // Нет параметров для Rest-HttpGet - надо орать!
                        Message.MsgReason.append( "В шаблоне для синхронной-обработки " ).append( Message.MessageTemplate4Perform.getPropExeMetodExecute() ).append( " недостаточно параметров для Rest-HttpGet вклюая host/url/логин/пароль");
                        MessageReceive_Log.error("[{}] {}", Queue_Id, Message.MsgReason.toString());
                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, Message.MsgReason.toString(), 3242,
                               MessageReceive_Log);
                        return -36L;
                    }
                    String EndPointUrl;
                    /* используем Java 21 HTTP Client*/
                    HttpClient ApiRestHttpClient = getCloseableHttpClient(  messageQueueVO,  Message ,  false,
                                                                            theadDataAccess, MessageReceive_Log);
                    if ( ApiRestHttpClient == null) {
                        return -36L;
                    }
                    // Формируем URL для вызова Http-Get/?queue_id или Http-Post {JSON}
                    if ( StringUtils.substring(Message.MessageTemplate4Perform.getPropHost(),0,"http".length()).equalsIgnoreCase("http") )
                        EndPointUrl =  Message.MessageTemplate4Perform.getPropHost() +
                                       Message.MessageTemplate4Perform.getPropUrl();
                    else
                        EndPointUrl = "http://" + Message.MessageTemplate4Perform.getPropHost() +
                                                  Message.MessageTemplate4Perform.getPropUrl();

                    try {
                        String RestResponse=null;
                        if ( Message.MessageTemplate4Perform.getPropExeMetodExecute().equals(Message.MessageTemplate4Perform.WebRestExeMetod) )
                        { RestResponse = MessageHttpSend.WebRestExecGET( ApiRestHttpClient, EndPointUrl, Queue_Id, Message.MessageTemplate4Perform,
                                                                         ApplicationProperties.ApiRestWaitTime,  MessageReceive_Log);
                         }
                        if ( Message.MessageTemplate4Perform.getPropExeMetodExecute().equals(Message.MessageTemplate4Perform.WebJsonExeMetod) )
                        { // отправляем в Rest то, что получили внутри Soap
                            String jsonPrettyPrintString;
                            try {
                                //
                                JSONObject xmlJSONObj = XML.toJSONObject(Message.XML_Request_Method.toString());
                                jsonPrettyPrintString = xmlJSONObj.toString(2);
                                if (Message.MessageTemplate4Perform.getIsDebugged())
                                    MessageReceive_Log.warn("[{}] JSON-HttpForvard готов:{}", Queue_Id, jsonPrettyPrintString);
                             }
                             catch (JSONException e) {
                            System.err.println("[" + Queue_Id + "] Не смогли преобразовать XML_Request_Method `" + Message.XML_Request_Method + "` в JSON: " + e);
                                 MessageReceive_Log.error("[{}] Не смогли преобразовать XML_Request_Method `{}` в JSON: {}", Queue_Id, Message.XML_Request_Method, e.getMessage());
                                 theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id,"Ошибка синхронного вызова обработчика: не смогли преобразовать XML в JSON:" + sStackTrace.strInterruptedException(e), 3244,
                                         MessageReceive_Log);
                                 return -38L;
                            }
                            RestResponse = MessageHttpSend.WebRestExecPOSTJSON(ApiRestHttpClient,EndPointUrl, Queue_Id, Message.MessageTemplate4Perform,
                                    ApplicationProperties.ApiRestWaitTime, jsonPrettyPrintString, MessageReceive_Log);

                        }
                        if (Message.MessageTemplate4Perform.getIsDebugged())
                            MessageReceive_Log.info("[{}] MetodExec.{}: `{}?queue_id={}` RestResponse=({})", Queue_Id, Message.MessageTemplate4Perform.getPropExeMetodExecute(), EndPointUrl, String.valueOf(Queue_Id), RestResponse);

                    } catch ( Exception e) {
                        System.err.println("[" + Queue_Id + "] Ошибка синхронного вызова обработчика "+ Message.MessageTemplate4Perform.getPropExeMetodExecute()+ "(" + EndPointUrl + ")" + e.getMessage() ); //e.printStackTrace();
                        // возмущаемся,
                        Message.MsgReason.append('[').append(Queue_Id ).append( "] Ошибка синхронного вызова REST обработчика (").append( EndPointUrl).append( "):" ).append( e );
                        MessageReceive_Log.error("[{}] Ошибка синхронного вызова REST обработчика {}({}):{}",
                                                Queue_Id, Message.MessageTemplate4Perform.getPropExeMetodExecute(), EndPointUrl, sStackTrace.strInterruptedException(e));
                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id,"Ошибка синхронного вызова обработчика  "+ Message.MessageTemplate4Perform.getPropExeMetodExecute()+ "(" + EndPointUrl + "):" + sStackTrace.strInterruptedException(e), 3244,
                                MessageReceive_Log);
                        try {
                            ApiRestHttpClient.close();

                        } catch ( Exception IOe) {
                            MessageReceive_Log.error("[{}] И ещё проблема с ApiRestHttpClient.close()...{}", Queue_Id, IOe.getMessage() );
                            System.err.println("[" + Queue_Id + "] И ещё проблема с ApiRestHttpClient.close()...\"" + IOe.getMessage() ); //IOe.printStackTrace();
                        }
                        return -37L;
                    }
                    try {
                        ApiRestHttpClient.close();
                    } catch ( Exception IOe) {
                        MessageReceive_Log.error("[{}] И ещё проблема с ApiRestHttpClient.close()...{}", Queue_Id, IOe.getMessage() );
                        System.err.println("[" + Queue_Id + "] И ещё проблема с ApiRestHttpClient.close()...\"" + IOe.getMessage() ); //IOe.printStackTrace();
                    }
                }

                if (Message.MessageTemplate4Perform.getPropExeMetodExecute() != null) {
                    // Был обработчик, нужен результат.
                    // Проверяем готовность результата
                    if (MessageUtils.isMessageQueue_Direction_EXEIN(theadDataAccess, Queue_Id, messageQueueVO, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log )) {
                        // Если статус EXEIN , сообщение выполнено, либо нормально, либо с ошибкой смотрим на Confirmation
                        // если на интерфейсе в типе сообщения URL_SOAP_ACK = REST- это значит, что Confirmation в БД не пишем
                        is_NoConfirmation = // Признак на типе сообщения, что Confirmation формируется в памяти, messageDetails.XML_MsgConfirmation
                                MessageRepositoryHelper.isNoConfirmation4MessageTypeURL_SOAP_Ack_2_Operation(messageQueueVO.getOperation_Id(), MessageReceive_Log);
                       if ( !is_NoConfirmation ) { // Если признака "NoConfirmation" на типе сообщения нет, значит положено читать из БД
                           // ReadConfirmation очищает Message.XML_MsgConfirmation и помещает туда считанный из БД Confirmation
                        int ConfirmationRowNum = MessageUtils.ReadConfirmation(theadDataAccess, Queue_Id, Message, MessageReceive_Log);
                        if (ConfirmationRowNum < 1) {
                            // Ругаемся, что обработчик не сформировал Confirmation
                            Message.MsgReason.append("[").append(Queue_Id).append("] прикладной обработчик входящего сообщения не сформировал Confirmation, нарушено соглашение о взаимодействии с Шиной");
                            MessageReceive_Log.error("[{}] {}", Queue_Id, Message.MsgReason);
                            theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, Message.MsgReason.toString(), 3245,
                                    MessageReceive_Log);
                            return -38L;
                        }
                      }
                    } else {
                        // Ругаемся, что обработчик не выставил признак статус EXEIN
                        Message.MsgReason.append("[").append(Queue_Id).append("] обработчик не выставил признак статус EXEIN, нарушено соглашение о взаимодействии с Шиной");
                        MessageReceive_Log.error("[{}] {}", Queue_Id, Message.MsgReason);
                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, Message.MsgReason.toString(), 3247,
                                MessageReceive_Log);
                        return -39L;
                    }
                    // Проверяем, создавалось ли OUT-сообщение в Синхронном обработчике
                    Link_Queue_Id = MessageUtils.get_SelectLink_Queue_Id(theadDataAccess, Queue_Id, messageQueueVO, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                }
                else
                { // Формируем псевдо XML_MsgConfirmation из
                    Message.XML_MsgConfirmation.setLength(0);
                    Message.XML_MsgConfirmation.append(XMLchars.OpenTag + XMLchars.TagConfirmation + XMLchars.CloseTag
                            + XMLchars.OpenTag + XMLchars.NameTagFaultResult + XMLchars.CloseTag
                            + "0"
                            + XMLchars.OpenTag + XMLchars.EndTag + XMLchars.NameTagFaultResult + XMLchars.CloseTag
                            + XMLchars.OpenTag + XMLchars.NameTagFaultTxt + XMLchars.CloseTag
                            + "Success"
                            + XMLchars.OpenTag + XMLchars.EndTag + XMLchars.NameTagFaultTxt + XMLchars.CloseTag
                     + XMLchars.OpenTag + XMLchars.EndTag + XMLchars.TagConfirmation + XMLchars.CloseTag
                    );

                }
                if ( Link_Queue_Id != null) // Обрабатываем порожденное сообщение
                { // Проверяем в цикле периодически - спорадически готово ли OUT
                    jakarta.jms.Connection Qconnection = null;
                    PerformTextMessageJMSQueue performTextMessageJMSQueue =null;

                    if (!is_NoWait4Sender) { // признака НЕ-ждать-связанного сообщения нет, надо дождаться окончания от Sender-а, ибо данный вызов внешней системы синхолнный
                        if (Message.MessageTemplate4Perform.getIsDebugged())
                            MessageReceive_Log.warn("[{}] Проверяем в цикле периодически - готово ли OUT Link_Queue_Id={}", Queue_Id, Link_Queue_Id);
                        theadDataAccess.doUPDATE_MessageQueue_ExeIN2PostIN(Queue_Id, "Ожидаем завершения обработки Q=" + Link_Queue_Id.toString(), MessageReceive_Log);

                        int theadNum = MessageUtils.get_SelectLink_msg_InfostreamId(theadDataAccess, Link_Queue_Id, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                        ////////////////////////////////
                        /// Посылаем сообщение в Очередь - для ускорения !!!
                        String MessageDirectionsCode = null;
                        performTextMessageJMSQueue = new PerformTextMessageJMSQueue();

                        if (theadNum > 0) {
                            MessageDirectionsCode = MessageRepositoryHelper.look4MessageDirectionsCode_4_Num_Thread(theadNum, MessageReceive_Log);

                            //PerformTextMessageJMSQueue.JMSQueueContext QueueContext;
                            try {
                                if (Message.MessageTemplate4Perform.getIsDebugged())
                                    MessageReceive_Log.info("[{}] Пробуем отправить сообщение QUEUE_ID: {} в очередь сообщений ActiveMQ 'Q.{}.IN'", Queue_Id, Link_Queue_Id, MessageDirectionsCode);

                                Qconnection = performTextMessageJMSQueue.SendTextMessageJMSQueue(
                                        "{ \"QUEUE_ID\": \"" + Link_Queue_Id.toString() + "\" }",
                                        "Q." + MessageDirectionsCode + ".IN",
                                        StoreMQpooledConnectionFactory.MQpooledConnectionFactory
                                );
                            } catch (JMSException e) {
                                MessageReceive_Log.warn("[{}] НЕ удалось отправить сообщение Link_Queue_Id: {} в очередь сообщений ActiveMQ 'Q.{}.IN', fault:{}",
                                                Queue_Id, Link_Queue_Id, MessageDirectionsCode, e.getMessage());
                                Message.MsgReason.append(" НЕ удалось отправить сообщение Link_Queue_Id: " + Link_Queue_Id + " в очередь сообщений ActiveMQ 'Q." + MessageDirectionsCode + ".IN':" + e.getMessage());
                                // return Queue_Id;
                                Qconnection = null;
                            }
                            if (Qconnection != null) {
                                if (Message.MessageTemplate4Perform.getIsDebugged())
                                    MessageReceive_Log.info("[{}] Отправили сообщение Link_Queue_Id: {} в очередь сообщений ActiveMQ 'Q.{}.IN'",
                                            Queue_Id, Link_Queue_Id, MessageDirectionsCode);
                            }
                        }
                    }
                    else {
                        if ( Message.MessageTemplate4Perform.getIsDebugged() )
                            MessageReceive_Log.warn("[{}] выставлен is_NoWait4Sender: отправка OUT Link_Queue_Id={} должна быть произведена при `ExeMetod=web-json` в секции ConfigPostExec.prop",
                                    Queue_Id, +Link_Queue_Id);
                    }

                    boolean isLink_Queue_Finish=false;
                    // # hermes.api-rest-wait-time=1200
                    int try_count = 0; // вынесли, что бы печаталось
                    int time4wait = 0;
                    if (!is_NoWait4Sender) { // признака НЕ-ждать-связанного сообщения нет, надо дождаться окончания от Sener-а, ибо данный вызов внешней системы синхолнный

                        // Int time4waitMessageReplyQueue=0; // Нельзя ждать весь тайм-аут на jms-QUEUE, т.к. запрос может взять нет тот Sender, который пронимал сообщение
                        Integer ShortRetryCountPostExec = Message.MessageTemplate4Perform.getShortRetryCountPostExec();
                        Integer ShortRetryIntervalPostExec = Message.MessageTemplate4Perform.getShortRetryIntervalPostExec();
                        Integer LongRetryCountPostExec = Message.MessageTemplate4Perform.getLongRetryCountPostExec();
                        Integer LongRetryIntervalPostExec = Message.MessageTemplate4Perform.getLongRetryIntervalPostExec();
                        if (Message.MessageTemplate4Perform.getIsDebugged())
                            MessageReceive_Log.warn("[{}] Time-out calculate: ShortRetryCountPostExec={} ; ShortRetryIntervalPostExec={} ; LongRetryCountPostExec={} ; LongRetryIntervalPostExec={}",
                                    Queue_Id, ShortRetryCountPostExec, ShortRetryIntervalPostExec, LongRetryCountPostExec, LongRetryIntervalPostExec);
                        if ((LongRetryIntervalPostExec != null) &&
                                (LongRetryCountPostExec != null)) {
                            //time4waitMessageReplyQueue = LongRetryIntervalPostExec * LongRetryCountPostExec;
                            try_count = (LongRetryIntervalPostExec * LongRetryCountPostExec) / 2;
                        }
                        if ((ShortRetryCountPostExec != null) &&
                                (ShortRetryIntervalPostExec != null)) {
                            //time4waitMessageReplyQueue = time4waitMessageReplyQueue + ( ShortRetryIntervalPostExec * ShortRetryCountPostExec );
                            try_count = try_count +
                                    (ShortRetryIntervalPostExec * ShortRetryCountPostExec) / 2;
                        }

                        if (try_count == 0) {   //time4waitMessageReplyQueue = ApplicationProperties.ApiRestWaitTime/1000;
                            try_count = ApplicationProperties.ApiRestWaitTime / (2 * 60 ); // (2 * 1000); ApiRestWaitTime в секундах!
                            if (try_count == 0) try_count = 1;
                        }
                        ///! try_count = 1;
                        time4wait = try_count * 2;

                        while ((!isLink_Queue_Finish) && (try_count > 0)) {
                            try {
                                if (Qconnection == null) // Если не удалось присоединиться к JMS
                                    Thread.sleep(2 * 1000);
                                else {
                                    if (performTextMessageJMSQueue.ReadTextMessageReplyQueue(2 * 1000, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log) != null)
                                        Qconnection = null; // сообщение зачитано, но если исходящее не готово( потому что его взял нет тот Sender, который прочимал сообщение), то надо проверять по Taine-out в цикле дальше
                                }
                                //////////////////////////////////////
                                try_count = try_count - 1;
                            } catch (JMSException | InterruptedException e) { //
                                Qconnection = null; // что-то не так с брокером, надо переходить на цикл с ожиданием sleep( 2 * 1000);
                                MessageReceive_Log.error("[{}] Message ReadTextMessageReplyQueue() ExeIN2PostIN wait Task: is interrupted: {}", Queue_Id, e.getMessage());
                                System.err.println("Message ReadTextMessageReplyQueue() ExeIN2PostIN wait Task[" + Queue_Id + "]: is interrupted: ");
                                System.err.println(e.getMessage()); // .printStackTrace();
                            }
                            if (Message.MessageTemplate4Perform.getIsDebugged())
                                MessageReceive_Log.warn("[{}] Начинаем проверять в цикле периодически - готово ли OUT, try_count={} в течении {} секунд",
                                                            Queue_Id, String.valueOf(try_count), time4wait);

                            isLink_Queue_Finish = MessageUtils.isLink_Queue_Finish(theadDataAccess, Link_Queue_Id, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                            if (isLink_Queue_Finish) {

                                try_count = 0;
                            }
                        }
                        // останавливаем jms-Connection !
                         performTextMessageJMSQueue.Stop_and_Close_MessageJMSQueue( Queue_Id,  MessageReceive_Log );
                    }
                    else {// is_NoWait4Sender == true !
                        isLink_Queue_Finish = true;
                    }


                    if ( isLink_Queue_Finish)
                    { // Считаем, что как то готово
                        if ( Message.MessageTemplate4Perform.getIsDebugged() )
                        MessageReceive_Log.info("[{}] Считаем, что как то исходящее готово ExeMetod 4 PostExec =`{}`, is_NoWait4Sender=`{}` getMsgAnswXSLT:{} getMsgAnswXSLT: {}", Queue_Id,
                                        Message.MessageTemplate4Perform.getPropExeMetodPostExec(), is_NoWait4Sender,
                                (Message.MessageTemplate4Perform.getAckAnswXSLT() != null) ? "заполнен": "пуст",
                                (Message.MessageTemplate4Perform.getMsgAnswXSLT() != null) ? "заполнен": "пуст"
                        );
                        if ( (!is_NoWait4Sender) && //на Типе сообщения НЕ стоит "NoWait4Sender" - следовательно, рассчитываем считать Confirmation из порожденного OUT
                                (Message.MessageTemplate4Perform.getAckAnswXSLT() != null) // наличие секции AckAnswXSLT является признаком, что Confirmation из порожденного OUT
                            )
                        {
                            // надо читать ответ из Confirmation порожденного OUT
                            if ( Message.MessageTemplate4Perform.getIsDebugged() )
                                MessageReceive_Log.warn("[{}] for XSLT Confirmation Link_Queue={} use AckAnswXSLT: {}", Queue_Id, Link_Queue_Id, Message.MessageTemplate4Perform.getAckAnswXSLT());
                            // ReadConfirmation очищает Message.XML_MsgConfirmation и помещает туда считанный из БД Confirmation
                            int ConfirmationRowNum = MessageUtils.ReadConfirmation(theadDataAccess, Link_Queue_Id, Message, MessageReceive_Log);
                            if (ConfirmationRowNum < 1) {
                                // Ругаемся, что обработчик не сформировал Confirmation
                                String Link_Queue_Direction = MessageUtils.get_Link_Queue_Finish(theadDataAccess, Link_Queue_Id, Message.XML_MsgConfirmation,
                                                                                    Message.MessageTemplate4Perform.getIsDebugged(),  MessageReceive_Log);
                                if (( Link_Queue_Direction != null ) && (!Message.XML_MsgConfirmation.isEmpty()) )
                                    switch ( Link_Queue_Direction )
                                    { case XMLchars.DirectERROUT:
                                        Message.MsgReason.append("[").append(Queue_Id).append("] при взаимодействии с внешней система на событие (")
                                                          .append(Link_Queue_Id)
                                                          .append(") произошёл сбой: `")
                                                          .append( Message.XML_MsgConfirmation )
                                                          .append("`");
                                            break;
                                        case XMLchars.DirectATTNOUT:
                                        case XMLchars.DirectDELOUT:
                                            Message.MsgReason.append("[").append(Queue_Id).append("] обработчик Исходящего события (")
                                                             .append(Link_Queue_Id).append(") не сформировал Confirmation, выставлен статус события (")
                                                             .append(Link_Queue_Direction).append("), нарушено соглашение о взаимодействии с Шиной");
                                    }
                                else {
                                       Message.MsgReason.append("[").append(Queue_Id)
                                                        .append("] обработчик Исходящего события (")
                                                        .append(Link_Queue_Id).append(") не сформировал Confirmation, статус события не определён, нарушено соглашение о взаимодействии с Шиной");

                                }
                                MessageReceive_Log.error( Message.MsgReason.toString());
                                theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, Message.MsgReason.toString(), 3245,
                                        MessageReceive_Log);
                                return -40L;
                            }
                            String Passed_Confirmation4AckAnswXSLT = null;
                            try {
                                Passed_Confirmation4AckAnswXSLT = XMLutils.ConvXMLuseXSLT30(Queue_Id,
                                        Message.XML_MsgConfirmation.toString(), //
                                        Message.MessageTemplate4Perform.getAckAnswXSLT_processor(), Message.MessageTemplate4Perform.getAckAnswXSLT_xsltCompiler(), Message.MessageTemplate4Perform.getAckAnswXSLT_xslt30Transformer(),
                                        Message.MessageTemplate4Perform.getAckAnswXSLT(),  // через AckAnswXSLT
                                        Message.MsgReason, // результат для MsgReason помещаем сюда
                                        ConvXMLuseXSLTerr,
                                        MessageReceive_Log,
                                        Message.MessageTemplate4Perform.getIsDebugged()
                                );
                            } catch (SaxonApiException exception) {
                                MessageReceive_Log.error("[{}] {}: XSLTExt-преобразователь Confirmation:`{}`", Queue_Id, Queue_Direction, Message.MessageTemplate4Perform.getAckAnswXSLT());
                                theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для обработки Confirmation " + ConvXMLuseXSLTerr + " :" + Message.MessageTemplate4Perform.getAckAnswXSLT(), 3249,
                                        MessageReceive_Log);
                                return -42L;
                            }
                            if (Passed_Confirmation4AckAnswXSLT.equals(XMLchars.EmptyXSLT_Result)) {
                                // эксперимент, проверяем, иначе приходит пустой faultString
                                Message.MsgReason.append( ConvXMLuseXSLTerr.toString() );
                                MessageReceive_Log.error("[{}}] Шаблон для XSLT-обработки Confirmation({})", Queue_Id, Message.MessageTemplate4Perform.getAckAnswXSLT());
                                MessageReceive_Log.error("[{}] Passed_Confirmation4AckAnswXSLT:{}" , Queue_Id, ConvXMLuseXSLTerr);
                                MessageReceive_Log.error("[{}] Ошибка преобразования XSLT {} для обработки Confirmation `{}`", Queue_Id, ConvXMLuseXSLTerr , Message.MsgReason.toString());
                                theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для обработки Confirmation " + ConvXMLuseXSLTerr.toString() + " :" + Message.MsgReason.toString(), 3251,
                                        MessageReceive_Log);
                                return -43L;

                            }
                            Message.XML_MsgResponse.append( Passed_Confirmation4AckAnswXSLT );
                            //.substring(XMLchars.xml_xml.length()) // НЕ берем после <?xml version="1.0" encoding="UTF-8"?>, Property.OMIT_XML_DECLARATION = "yes"
                            if ( Message.MessageTemplate4Perform.getIsDebugged() )
                            MessageReceive_Log.warn("[{}] возвращаем результат от исходящего {} сообщения ({})" , Queue_Id, Link_Queue_Id,  Message.XML_MsgResponse );
                            // Устанавливаем признак завершения работы
                            theadDataAccess.doUPDATE_MessageQueue_ExeIn2DelIN(Queue_Id, MessageReceive_Log);
                            return  0L;
                        }
                        //MessageReceive_Log.warn("[" + Queue_Id + "]: Check ==> getConfigPostExec=`{}`, MsgAnswXSLT=`{}` ", Message.MessageTemplate4Perform.getConfigPostExec() , Message.MessageTemplate4Perform.getMsgAnswXSLT());

                        if ((Message.MessageTemplate4Perform.getConfigPostExec()!= null) &&
                                (Message.MessageTemplate4Perform.getMsgAnswXSLT() != null ) &&
                                (Message.MessageTemplate4Perform.getPropExeMetodPostExec() != null) )
                         { // Есть Post-обработчик , работающий ПОВЕРХ результата порожденного OUT-сообщения
                            // надо читать ответ из Confirmation родного OUT, куда дополнительный обработчик положит Confirmation, перезаписав его
                            // или обработчик порожденного OUT-сообщения перезаписывает Confirmation входящего по результатам прикладной обработки Confirmation от Link_Queue
                            /////////////////////////////////////////////////
                            if ( Message.MessageTemplate4Perform.getPropExeMetodPostExec().equals(Message.MessageTemplate4Perform.WebRestExeMetod) )
                            { // 2.2) Это Rest-HttpGet-вызов

                                if ((Message.MessageTemplate4Perform.getPropHostPostExec() == null) ||
                                        (Message.MessageTemplate4Perform.getPropUserPostExec() == null) ||
                                        (Message.MessageTemplate4Perform.getPropPswdPostExec() == null) ||
                                        (Message.MessageTemplate4Perform.getPropUrlPostExec() == null)
                                        // || (Message.MessageTemplate4Perform.getPropQueryPostExec() == null) // раньше СУСу нужны были специфические параметры в виде
                                   ) {
                                    // Нет параметров для Rest-HttpGet - надо орать!
                                    Message.MsgReason.setLength(0);Message.MsgReason.trimToSize();
                                    Message.MsgReason.append("[" ).append(Queue_Id).append("] В шаблоне для пост-обработки не хватает параметров для Rest-HttpGet: PropHostPostExec || PropUserPostExec || PropPswdPostExec || PropUrlPostExec");

                                    MessageReceive_Log.error("[{}] В шаблоне для пост-обработки {} нет параметров для Rest-HttpGet, включая логин/пароль", Queue_Id, Message.MessageTemplate4Perform.getPropExeMetodPostExec());
                                    MessageReceive_Log.error("[{}] В шаблоне для пост-обработки `{}` не хватает параметров для Rest-HttpGet: " +
                                                    "getPropHostPostExec `{}` || getPropUserPostExec `{}` || getPropPswdPostExec `{}` || getPropUrlPostExec `{}` || getPropQueryPostExec `{}`",
                                            Queue_Id, Message.MessageTemplate4Perform.getConfigPostExec(),
                                            Message.MessageTemplate4Perform.getPropHostPostExec(), Message.MessageTemplate4Perform.getPropUserPostExec(), Message.MessageTemplate4Perform.getPropPswdPostExec(),
                                            Message.MessageTemplate4Perform.getPropUrlPostExec(), Message.MessageTemplate4Perform.getPropQueryPostExec()
                                            );
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id,
                                            "В шаблоне для пост-обработки " + Message.MessageTemplate4Perform.getPropExeMetodPostExec() + " нет параметров для Rest-HttpGet, включая логин/пароль", 3253,
                                            MessageReceive_Log);
                                    return -46L;
                                }
                                // Готовим Rest-call
                                String EndPointUrl = null;
                                HttpClient ApiRestHttpClient=null;
                                int restResponseStatus = 0;
                                // HashMap<String, String > HttpGetParams = new HashMap<String, String >();
                                try {

                                    if (StringUtils.substring(Message.MessageTemplate4Perform.getPropHostPostExec(), 0, "http".length()).equalsIgnoreCase("http"))
                                        EndPointUrl = Message.MessageTemplate4Perform.getPropHostPostExec() +
                                                      Message.MessageTemplate4Perform.getPropUrlPostExec();
                                    else
                                        EndPointUrl = "http://" + Message.MessageTemplate4Perform.getPropHostPostExec() +
                                                                  Message.MessageTemplate4Perform.getPropUrlPostExec();
                                    // Ставим своего клиента !
                                    ApiRestHttpClient = getCloseableHttpClient( messageQueueVO,  Message, true, theadDataAccess, MessageReceive_Log);
                                    // SSLUtil.turnOffSslChecking();
                                    if ( ApiRestHttpClient == null) // ErrIN выставлен, выходим
                                        return -36L;

                                    if (Message.MessageTemplate4Perform.getIsDebugged())
                                        MessageReceive_Log.info("[{}] MessageTemplate4Perform.getPropQueryPostExec:'{}'", messageQueueVO.getQueue_Id(), Message.MessageTemplate4Perform.getPropQueryPostExec());
                                    String queryEndPointUrl;
                                    if (Message.MessageTemplate4Perform.getPropQueryPostExec() != null)
                                        queryEndPointUrl = EndPointUrl + "?" + Message.MessageTemplate4Perform.getPropQueryPostExec() + "=" + Link_Queue_Id.toString() ;
                                    else queryEndPointUrl = EndPointUrl + "?queue_id=" + String.valueOf(Queue_Id)+ "&Link_Queue_Id=" + Link_Queue_Id.toString() ;

                                    /*int numOfParams = MessageHttpSend.setHttpGetParams(messageQueueVO.getQueue_Id(),
                                                                                        Message.MessageTemplate4Perform.getPropQueryPostExec(), Link_Queue_Id.toString(),
                                                                                        HttpGetParams,
                                                                                        Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log );*/
                                        restResponseStatus =  MessageHttpSend.WebRestExePostExec(ApiRestHttpClient, queryEndPointUrl, Queue_Id,
                                                                                              Message.MessageTemplate4Perform, ApplicationProperties.ApiRestWaitTime, MessageReceive_Log );

                                    try {
                                            ApiRestHttpClient.close();

                                    } catch ( Exception IOe) {
                                        MessageReceive_Log.error( "[{}] И ещё проблема с ApiRestHttpClient.close()...{}", Queue_Id, IOe.getMessage());
                                        System.err.println("[" + Queue_Id + "] И ещё проблема с ApiRestHttpClient.close()...\" пост-обработки" + IOe.getMessage() ); // IOe.printStackTrace();
                                    }

                                } catch (Exception e ) { //  | java.security.KeyManagementException | java.security.NoSuchAlgorithmException e 
                                    // ???? Возмущаемся, но оставляем сообщение в ResOUT что бы обработчик в кроне мог доработать - что-то не видно про "ResOUT"

                                    Message.MsgReason.append("[").append(Queue_Id).append("] Ошибка вызова пост-обработки HttpGet(").append(EndPointUrl).append("), статус[").append(restResponseStatus).append("]:").append(e.getMessage());
                                    MessageReceive_Log.error("[{}] Ошибка пост-обработки HttpGet({}):{}", Queue_Id, EndPointUrl, e.toString());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id,
                                            "Ошибка пост-обработки HttpGet(" + EndPointUrl + "):" + sStackTrace.strInterruptedException(e), 3255,
                                            MessageReceive_Log);
                                    try {
                                        if ( ApiRestHttpClient != null)
                                            ApiRestHttpClient.close();

                                    } catch ( Exception IOe) {
                                        MessageReceive_Log.error("[{}] И ещё проблема с ApiRestHttpClient.close()...{}", Queue_Id, IOe.getMessage());
                                        System.err.println("[" + Queue_Id + "] И ещё проблема с ApiRestHttpClient.close()...\" пост-обработки" + IOe.getMessage() ); //IOe.printStackTrace();
                                    }
                                    return -47L;
                                }
                                // Проверяем готовность результата
                                if (! MessageUtils.isMessageQueue_Direction_EXEIN(theadDataAccess, Queue_Id, messageQueueVO, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log ))
                                {
                                    // Ругаемся, что обработчик не выставил признак статус EXEIN
                                    Message.MsgReason.setLength(0); Message.MsgReason.trimToSize();
                                    Message.MsgReason.append("[" + Queue_Id + "] При вызове Post-обработчика HttpGet(" + EndPointUrl + ")статус[" +restResponseStatus + "]:не выставлен признак статус EXEIN, нарушено соглашение о взаимодействии с Шиной");
                                    MessageReceive_Log.error( Message.MsgReason.toString());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, Message.MsgReason.toString(), 3248,
                                            MessageReceive_Log);
                                    return -48L;
                                }
                            } // закончили Rest-Post-обработку
                              // обработчик порожденного OUT-сообщения перезаписывает Confirmation, его надо пере-зачитать и обработать MsgAnswXSLT

                                if ( Message.MessageTemplate4Perform.getIsDebugged() )
                                    MessageReceive_Log.info("[{}]: ожидается, что обработчик порожденного OUT-сообщения перезаписывает Confirmation, MsgAnswXSLT: {}", Queue_Id, Message.MessageTemplate4Perform.getMsgAnswXSLT());
                                // ReadConfirmation очищает Message.XML_MsgConfirmation и помещает туда считанный из БД Confirmation
                                int ConfirmationRowNum = MessageUtils.ReadConfirmation(theadDataAccess, Queue_Id, Message, MessageReceive_Log);
                                if (ConfirmationRowNum < 1) {
                                    // Ругаемся, что обработчик не сформировал Confirmation
                                    Message.MsgReason.append("[").append(Queue_Id).append("] обработчик порожденного Исходящего события не сформировал Confirmation, нарушено соглашение о взаимодействии с Шиной");
                                    MessageReceive_Log.error( Message.MsgReason.toString());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, Message.MsgReason.toString(), 3245,
                                            MessageReceive_Log);
                                    return -49L;
                                }
                                String Passed_Confirmation4MsgAnswXSLT = null;
                                try {
                                    Passed_Confirmation4MsgAnswXSLT = XMLutils.ConvXMLuseXSLT30(Queue_Id,
                                            Message.XML_MsgConfirmation.toString(), //
                                            Message.MessageTemplate4Perform.getMsgAnswXSLT_processor(), Message.MessageTemplate4Perform.getMsgAnswXSLT_xsltCompiler(), Message.MessageTemplate4Perform.getMsgAnswXSLT_xslt30Transformer(),
                                            Message.MessageTemplate4Perform.getMsgAnswXSLT(),  // через AckAnswXSLT
                                            Message.MsgReason, // результат для MsgReason помещаем сюда
                                            ConvXMLuseXSLTerr,
                                            MessageReceive_Log, Message.MessageTemplate4Perform.getIsDebugged());
                                } catch (SaxonApiException exception) {
                                    MessageReceive_Log.error("[{}] {}: XSLTExt-преобразователь Confirmation:{{}}",  Queue_Id, Queue_Direction, Message.MessageTemplate4Perform.getMsgAnswXSLT());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для обработки Confirmation " + ConvXMLuseXSLTerr.toString() + " :" + Message.MessageTemplate4Perform.getMsgAnswXSLT(), 3249,
                                            MessageReceive_Log);
                                    return -50L;
                                }
                                if (Passed_Confirmation4MsgAnswXSLT.equals(XMLchars.EmptyXSLT_Result)) {
                                    MessageReceive_Log.error("[{}] Шаблон для XSLT-обработки Confirmation({})", Queue_Id, Message.MessageTemplate4Perform.getMsgAnswXSLT());
                                    MessageReceive_Log.error("[{}] Passed_Confirmation4AckAnswXSLT:{}", Queue_Id, ConvXMLuseXSLTerr);
                                    MessageReceive_Log.error("[{}] Ошибка преобразования XSLT для обработки Confirmation {}",Queue_Direction, Message.MsgReason.toString());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для обработки Confirmation " + ConvXMLuseXSLTerr.toString() + " :" + Message.MsgReason.toString(), 3251,
                                            MessageReceive_Log);
                                    return -51L;

                                }
                                Message.XML_MsgResponse.append(Passed_Confirmation4MsgAnswXSLT);
                             //.substring(XMLchars.xml_xml.length()) // НЕ берем после <?xml version="1.0" encoding="UTF-8"?>, Property.OMIT_XML_DECLARATION = "yes"
                                if ( Message.MessageTemplate4Perform.getIsDebugged() )
                                    MessageReceive_Log.warn("[{}] возвращаем от исходящего {} сообщения ({})", Queue_Id, Link_Queue_Id, Message.XML_MsgResponse);
                                // Устанавливаем признак завершения работы
                                theadDataAccess.doUPDATE_MessageQueue_ExeIn2DelIN(Queue_Id, MessageReceive_Log);
                                return  0L;
                            /////////////////////////////////////////////////
                        }
                    }
                    else {
                        // Ругаемся, что исходящее сообщение не отработало за отведенное на это время
                        Message.MsgReason.append("[").append(Queue_Id).append("] - исходящее сообщение (").append(Link_Queue_Id).append(") не отработало за отведенное на это время (").append(time4wait).append(") с. [Msg_Status=3244]");
                        MessageReceive_Log.error("[{}] {}", Queue_Id, Message.MsgReason);
                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, Message.MsgReason.toString(), 3244,
                                MessageReceive_Log);
                        return -51L;

                    }

                }

                // преобразовываем результат собственного обработчика (когда связанного OUT-сообщения нет)
                if ( Message.MessageTemplate4Perform.getIsDebugged() ) {
                    MessageReceive_Log.warn("[{}] преобразовываем результат что: Confirmation`{}`", Queue_Id, Message.XML_MsgConfirmation );
                    MessageReceive_Log.warn("[{}] преобразовываем результат чем: getAckXSLT`{}`", Queue_Id, Message.MessageTemplate4Perform.getAckXSLT());
                }
                if (Message.MessageTemplate4Perform.getAckXSLT() != null)
                {
                    String Passed_Confirmation4AckXSLT = null;
                    try {
                        Passed_Confirmation4AckXSLT= XMLutils.ConvXMLuseXSLT30( Queue_Id,
                                Message.XML_MsgConfirmation.toString(), //
                                Message.MessageTemplate4Perform.getAckXSLT_processor(), Message.MessageTemplate4Perform.getAckXSLT_xsltCompiler(), Message.MessageTemplate4Perform.getAckXSLT_xslt30Transformer(),
                                Message.MessageTemplate4Perform.getAckXSLT(),  // через AckXSLT
                                Message.MsgReason, // результат для MsgReason помещаем сюда
                                ConvXMLuseXSLTerr,
                                MessageReceive_Log,
                                Message.MessageTemplate4Perform.getIsDebugged());
                    } catch ( SaxonApiException exception ) {
                        MessageReceive_Log.error("[{}] {} XSLTExt-преобразователь Confirmation:{{}}", Queue_Id, Queue_Direction, Message.MessageTemplate4Perform.getAckXSLT());
                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для обработки Confirmation " + ConvXMLuseXSLTerr.toString() + " :" + Message.MessageTemplate4Perform.getAckXSLT(), 3249,
                                MessageReceive_Log);
                        return -52L;
                    }
                    if ( Passed_Confirmation4AckXSLT.equals(XMLchars.EmptyXSLT_Result))
                    {
                        MessageReceive_Log.error("[{}] Шаблон для XSLT-обработки Confirmation `{}`", Queue_Id, Message.MessageTemplate4Perform.getAckXSLT() );
                        MessageReceive_Log.error("[{}] Passed_Confirmation4AckXSLT:{}", Queue_Id, ConvXMLuseXSLTerr);
                        MessageReceive_Log.error("[{}] Ошибка преобразования XSLT для обработки Confirmation{}", Queue_Id, Message.MsgReason.toString());
                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(Queue_Id, "Ошибка преобразования XSLT для обработки Confirmation " + ConvXMLuseXSLTerr.toString() + " :" + Message.MsgReason.toString(), 3251,
                                MessageReceive_Log);
                        return -53L;

                    }
                    Message.XML_MsgResponse.append( Passed_Confirmation4AckXSLT );
                    //.substring(XMLchars.xml_xml.length()) // НЕ берем после <?xml version="1.0" encoding="UTF-8"?>, Property.OMIT_XML_DECLARATION = "yes"
                    if ( Message.MessageTemplate4Perform.getIsDebugged() )
                        MessageReceive_Log.warn("[{}] возвращаем({})", Queue_Id, Message.XML_MsgResponse);
                }
                else // Помещаем Без преобразования
                {
                    if ( Message.MessageTemplate4Perform.getIsDebugged() )
                        MessageReceive_Log.warn("[{}] Шаблон для XSLT-обработки Confirmation({})", Queue_Id, Message.MessageTemplate4Perform.getAckXSLT());
                    Message.XML_MsgResponse.append(Message.XML_MsgConfirmation.toString());
                }

                // проверяем НАЛИЧИЕ пост-обработчика в Шаблоне
                if (( Message.MessageTemplate4Perform.getConfigPostExec() != null ) &&
                    ( Message.MessageTemplate4Perform.getPropExeMetodPostExec()  != null )){ // 1) ConfigPostExec не пуст и обозначен Метод!
                    messageQueueVO.setQueue_Direction(XMLchars.DirectPOSTIN);
                    if ( Message.MessageTemplate4Perform.getPropExeMetodPostExec().equals(Message.MessageTemplate4Perform.JavaClassExeMetod) )
                    { // 2.1) Это JDBC-обработчик
                        if ( Message.MessageTemplate4Perform.getEnvelopeXSLTPost() != null ) { // 2) EnvelopeXSLTPost
                            if (!Message.MessageTemplate4Perform.getEnvelopeXSLTPost().isEmpty()) {
                                if ( Message.MessageTemplate4Perform.getIsDebugged() )
                                    MessageReceive_Log.info("[{}] Шаблон EnvelopeXSLTPost для пост-обработки({})", Queue_Id, Message.MessageTemplate4Perform.getEnvelopeXSLTPost());
                                if ( Message.MessageTemplate4Perform.getIsDebugged() )
                                    MessageReceive_Log.info("[{}] Envelope4XSLTPost:{}", Queue_Id, MessageUtils.PrepareEnvelope4XSLTPost(messageQueueVO, Message.XML_MsgConfirmation));

                                String Passed_Envelope4XSLTPost;
                                try {
                                    Passed_Envelope4XSLTPost= XMLutils.ConvXMLuseXSLT30( messageQueueVO.getQueue_Id(),
                                            MessageUtils.PrepareEnvelope4XSLTPost( messageQueueVO, Message.XML_MsgConfirmation),  // Искусственный Envelope/Head/<Body>XML_MsgConfirmation</Body>
                                            Message.MessageTemplate4Perform.getEnvelopeXSLTPost_processor(), Message.MessageTemplate4Perform.getEnvelopeXSLTPost_xsltCompiler(), Message.MessageTemplate4Perform.getEnvelopeXSLTPost_xslt30Transformer(),
                                            Message.MessageTemplate4Perform.getEnvelopeXSLTPost(),  // через EnvelopeXSLTPost
                                            Message.MsgReason, // результат для MsgReason помещаем сюда
                                            ConvXMLuseXSLTerr,
                                            MessageReceive_Log,
                                            Message.MessageTemplate4Perform.getIsDebugged());
                                } catch ( SaxonApiException exception ) {
                                    MessageReceive_Log.error("{} [{}] XSLT-пост-преобразователь ответа:{{}}", Queue_Direction, Queue_Id, Message.MessageTemplate4Perform.getEnvelopeXSLTPost());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN( messageQueueVO.getQueue_Id(),
                                            "Ошибка преобразования XSLT для пост-обработки " + ConvXMLuseXSLTerr + " :" + Message.MessageTemplate4Perform.getEnvelopeXSLTPost(), 1235,
                                              MessageReceive_Log);
                                    //ConcurrentQueue.addMessageQueueVO2queue(  messageQueueVO, null, null,  monitoringQueueVO, MessageReceive_Log);
                                    //ConcurrentQueue.addMessageQueueVO2queue(  messageQueueVO, MessageUtils.PrepareEnvelope4XSLTPost( messageQueueVO,  Message, MessageReceive_Log),
                                    //        "Ошибка преобразования XSLT для пост-обработки " + ConvXMLuseXSLTerr + " :" + Message.MessageTemplate4Perform.getEnvelopeXSLTPost(),  monitoringQueueVO, MessageReceive_Log);
                                    return -101L;
                                }
                                if ( Passed_Envelope4XSLTPost.equals(XMLchars.EmptyXSLT_Result))
                                {
                                    MessageReceive_Log.error("[{}] Шаблон для пост-обработки({})", Queue_Id, Message.MessageTemplate4Perform.getEnvelopeXSLTPost());
                                    MessageReceive_Log.error("[{}] Envelope4XSLTPost:{}", Queue_Id, MessageUtils.PrepareEnvelope4XSLTPost(messageQueueVO, Message.XML_MsgConfirmation));
                                    MessageReceive_Log.error("[{}] Ошибка преобразования XSLT для пост-обработки {}", Queue_Id, Message.MsgReason.toString());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(messageQueueVO.getQueue_Id(),
                                            "Ошибка преобразования XSLT для пост-обработки " + ConvXMLuseXSLTerr + " :" + Message.MsgReason.toString(), 1236,
                                             MessageReceive_Log);
                                    return -102L;

                                }
                                /*
                                final int resultSQL = //XmlSQLStatement.ExecuteSQLincludedXML( theadDataAccess, Passed_Envelope4XSLTPost, messageQueueVO, Message, MessageReceive_Log);
                                    XmlSQLStatement.ExecuteSQLincludedXML(theadDataAccess, false, null, Passed_Envelope4XSLTPost, messageQueueVO, Message, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                */
                            int resultSQL;
                            if (Message.MessageTemplate4Perform.getIsExtSystemAccessPostExec()) // ExtSystemAccessPostExec для внешней системы
                            {
                                ExtSystemDataConnection extSystemDataConnection = new ExtSystemDataConnection(Queue_Id, MessageReceive_Log);
                                if ( extSystemDataConnection.ExtSystem_Connection == null ){
                                    Message.MsgReason.append("Ошибка на приёме сообщения - нет соединения с внешней базой данных (extSystemDataConnection return NULL), обратитесь к системному администратору !");
                                    return -33L;
                                }
                                resultSQL = XmlSQLStatement.ExecuteSQLincludedXML(theadDataAccess, true, extSystemDataConnection.ExtSystem_Connection ,
                                                                                  Passed_Envelope4XSLTPost, messageQueueVO, Message, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);
                                try {  extSystemDataConnection.ExtSystem_Connection.close();
                                } catch (SQLException e) {
                                    MessageReceive_Log.error("[{}] ExtSystem_Connection.close() fault:{}", Queue_Id, e.getMessage());
                                }
                            }
                            else // запуск пост-обработчика в собственной БД
                            resultSQL = XmlSQLStatement.ExecuteSQLincludedXML(theadDataAccess, false, null, Passed_Envelope4XSLTPost, messageQueueVO, Message, Message.MessageTemplate4Perform.getIsDebugged(), MessageReceive_Log);


                                if (resultSQL != 0) {
                                    MessageReceive_Log.error("[{}] Envelope4XSLTPost:{}", Queue_Id, MessageUtils.PrepareEnvelope4XSLTPost(messageQueueVO, Message.XML_MsgConfirmation));
                                    MessageReceive_Log.error("[{}] Ошибка ExecuteSQLinXML:{}", Queue_Id, Message.MsgReason.toString());
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(messageQueueVO.getQueue_Id(),
                                            "Ошибка ExecuteSQLinXML: " + Message.MsgReason.toString(), 1233,
                                              MessageReceive_Log);
                                    return -103L;
                                }
                                else
                                {if ( Message.MessageTemplate4Perform.getIsDebugged() )
                                    MessageReceive_Log.info("[{}] Исполнение (для пост-обработки) ExecuteSQLincludedXML() :={}", Queue_Id, resultSQL);
                                }
                            }
                            else
                            {   // Нет EnvelopeXSLTPost - надо орать! Прописан Java класс, а EnvelopeXSLTPost нет
                                MessageReceive_Log.error("[{}] В шаблоне для пост-обработки {} нет EnvelopeXSLTPost",Queue_Id , Message.MessageTemplate4Perform.getPropExeMetodPostExec());
                                theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(messageQueueVO.getQueue_Id(),
                                        "В шаблоне для пост-обработки " + Message.MessageTemplate4Perform.getPropExeMetodPostExec() + " нет EnvelopeXSLTPost", 1234,
                                          MessageReceive_Log);
                                return -104L;
                            }
                        }
                        else
                        { // Нет EnvelopeXSLTPost - надо орать!
                            MessageReceive_Log.error("[{}] В шаблоне для пост-обработки {} нет EnvelopeXSLTPost",Queue_Id , Message.MessageTemplate4Perform.getPropExeMetodPostExec());
                            theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(messageQueueVO.getQueue_Id(),
                                    "В шаблоне для пост-обработки " + Message.MessageTemplate4Perform.getPropExeMetodPostExec() + " нет EnvelopeXSLTPost", 1237,
                                      MessageReceive_Log);
                            return -105L;
                        }
                    }
                    else {
                        // if NOT ( Message.MessageTemplate4Perform.getPropExeMetodPostExec().equals(Message.MessageTemplate4Perform.JavaClassExeMetod) )
                        // значит, либо WebJsonExeMetod, либо WebRestExeMetod
                        if ( ( Message.MessageTemplate4Perform.getPropExeMetodPostExec().equals(Message.MessageTemplate4Perform.WebJsonExeMetod)) ||
                                ( Message.MessageTemplate4Perform.getPropExeMetodPostExec().equals(Message.MessageTemplate4Perform.WebRestExeMetod))
                        )
                        {
                            if ( Link_Queue_Id != null) // Обрабатываем порожденное сообщение
                            { // перечитываем по Link_Queue_Id
                              // и выполняем всё то, что делает Sender c исходящим
                                PerformQueueMessages4Send performQueueMessage4Send = new PerformQueueMessages4Send();

                                MessageDetails4Send Message_4_Send = new MessageDetails4Send();
                                MessageQueueVO message_4_SendQueueVO = new MessageQueueVO();
                                message_4_SendQueueVO.setQueue_Id( Link_Queue_Id );

                                if ( is_NoWait4Sender )  //isNoWaitSender4MessageTypeURL_SOAP_Ack_2_Operation
                                { long reading_Queue_Id =
                                    MessageUtils.readMessage_QueueVO( Link_Queue_Id, message_4_SendQueueVO, Message_4_Send, theadDataAccess, Message.MessageTemplate4Perform.getIsDebugged() , MessageReceive_Log );
                                    if ( reading_Queue_Id < 0 )
                                    {   // Не найдена запись Link_Queue= - надо орать!
                                        MessageReceive_Log.error("[{}]  для пост-обработки {} не найдена запись Link_Queue={}", Queue_Id, Message.MessageTemplate4Perform.getPropExeMetodPostExec(), Link_Queue_Id);
                                        theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(messageQueueVO.getQueue_Id(),
                                                "для пост-обработки " + Message.MessageTemplate4Perform.getPropExeMetodPostExec() + " не найдена запись Link_Queue=" + Link_Queue_Id, 1236,
                                                MessageReceive_Log);
                                        return -107L;
                                    }

                                    try {
                                        MessageReceive_Log.warn("[{}] performQueueMessage4Send:{} record  locked, Msg_InfoStreamId={}", messageQueueVO.getQueue_Id(), messageQueueVO.getQueue_Id(), messageQueueVO.getMsg_InfoStreamId());
                                        performQueueMessage4Send.performMessage( Message_4_Send, message_4_SendQueueVO, theadDataAccess, MessageReceive_Log);
                                    } catch (Exception e) {
                                        System.err.println("performMessage Exception Queue_Id:[" + messageQueueVO.getQueue_Id() + "] for Link_Queue=" + Link_Queue_Id.toString() + " :" + e.getMessage());
                                        e.printStackTrace();
                                        MessageReceive_Log.error("[{}] performMessage Exception for Link_Queue={}: {}", messageQueueVO.getQueue_Id(), Link_Queue_Id.toString(), e.getMessage());
                                        MessageReceive_Log.error("[{}] performMessage Exception for Link_Queue={}что то пошло совсем не так...", messageQueueVO.getQueue_Id(), Link_Queue_Id.toString());
                                    }
                                }
                                else {
                                    MessageReceive_Log.error("[{}]  для пост-обработки {} не установлен признак is_NoWait4Sender={}", Queue_Id, Message.MessageTemplate4Perform.getPropExeMetodPostExec(), is_NoWait4Sender);
                                    theadDataAccess.doUPDATE_MessageQueue_In2ErrorIN(messageQueueVO.getQueue_Id(),
                                            "для пост-обработки " + Message.MessageTemplate4Perform.getPropExeMetodPostExec() + " не найдена запись Link_Queue=" + Link_Queue_Id, 1237,
                                            MessageReceive_Log);
                                    return -108L;
                                }
                            }

                        }


                    }
                }
                // Устанавливаем признак завершения работы
                theadDataAccess.doUPDATE_MessageQueue_ExeIn2DelIN(Queue_Id, MessageReceive_Log );

                break;
        }
            return  0L;
    }

    private HttpClient getCloseableHttpClient( MessageQueueVO messageQueueVO, MessageDetails Message , boolean isPostExec,TheadDataAccess theadDataAccess,
                                                       Logger MessageReceive_Log) {
        // int ReadTimeoutInMillis = ApplicationProperties.ApiRestWaitTime * 1000;
        int ConnectTimeout = 5 ;
        SSLContext sslContext = MessageHttpSend.getSSLContext( Message.MsgReason );
        if ( sslContext == null ) {
            MessageReceive_Log.error("[{}] SSLContextBuilder fault: ({})", messageQueueVO.getQueue_Id(), Message.MsgReason.toString());
            Message.MsgReason.append("Внутренняя Ошибка SSLContextBuilder fault: (").append(Message.MsgReason.toString()).append(")");

            MessageUtils.ProcessingIn2ErrorIN(messageQueueVO, Message, theadDataAccess,
                    "Внутренняя Ошибка SSLContextBuilder fault: (" +  Message.MsgReason.toString() + ")",
                    null, MessageReceive_Log);
            return null;
        }
        boolean IsDebugged = Message.MessageTemplate4Perform.getIsDebugged();
        HttpClient ApiRestHttpClient;

        String PropUser;
        String PropPswd;
        boolean isPreemptive; // признак Preemptive аутентификации
        if ( isPostExec ) {
            PropUser= Message.MessageTemplate4Perform.getPropUserPostExec();
            PropPswd = Message.MessageTemplate4Perform.getPropPswdPostExec();
            isPreemptive = Message.MessageTemplate4Perform.getPreemptivePostExec();

            MessageReceive_Log.error("[{}] В шаблоне для пост-обработки `{}` не хватает параметров для Rest-HttpGet: " +
                            "getPropHostPostExec `{}` || getPropUserPostExec `{}` || getPropPswdPostExec `{}` || getPropUrlPostExec `{}` || getPreemptivePostExec `{}`",
                    messageQueueVO.getQueue_Id(), Message.MessageTemplate4Perform.getConfigPostExec(),
                    Message.MessageTemplate4Perform.getPropHostPostExec(), Message.MessageTemplate4Perform.getPropUserPostExec(), Message.MessageTemplate4Perform.getPropPswdPostExec(),
                    Message.MessageTemplate4Perform.getPropUrlPostExec(), Message.MessageTemplate4Perform.getPreemptivePostExec()
            );
        }
        else {
            PropUser = Message.MessageTemplate4Perform.getPropUser();
            PropPswd = Message.MessageTemplate4Perform.getPropPswd();
            isPreemptive = Message.MessageTemplate4Perform.getPreemptive();
        }
        if ( IsDebugged ) {
            MessageReceive_Log.info("[{}] try getCloseableHttpClient: PropUser=`{}` PropPswd=`{}` , isPreemptive=`{}`", messageQueueVO.getQueue_Id(), PropUser, PropPswd, isPreemptive);
        }
   try {
        if ( (PropUser!= null)
               && (!isPreemptive)  // adding the header to the HttpRequest and removing Authenticator
            )
        {
            RestPasswordAuthenticator restPasswordAuthenticator = new RestPasswordAuthenticator();
            Authenticator restApiPasswordAuthenticator  = restPasswordAuthenticator.getPasswordAuthenticator( PropUser, PropPswd );
            if ( IsDebugged ) {
                MessageReceive_Log.info("[{}] getCloseableHttpClient 4 Basic auth: PropUser=`{}` PropPswd=`{}`", messageQueueVO.getQueue_Id(), PropUser, PropPswd);
            }
            ApiRestHttpClient = HttpClient.newBuilder()
                    .authenticator( restApiPasswordAuthenticator )
                    .followRedirects(HttpClient.Redirect.ALWAYS)
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds( ConnectTimeout ) )
                    .build();
        }
        else { // adding the header to the HttpRequest
            if ( IsDebugged )
                MessageReceive_Log.info("[{}] getCloseableHttpClient 4 Preemptive auth : PropUser=`{}` or isPreemptive= (`{}`)", messageQueueVO.getQueue_Id(), PropUser, isPreemptive);
            ApiRestHttpClient = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .followRedirects(HttpClient.Redirect.ALWAYS)
                    .connectTimeout(Duration.ofSeconds( ConnectTimeout ))
                    .build();
        }

     } catch ( Exception e)
      {
          MessageReceive_Log.error("[{}]  getCloseableHttpClient: httpClientBuilder.build() fault", messageQueueVO.getQueue_Id());
              Message.MsgReason.append("Внутренняя Ошибка httpClientBuilder.build() fault");

              MessageUtils.ProcessingIn2ErrorIN(messageQueueVO, Message, theadDataAccess,
                      "Внутренняя Ошибка getCloseableHttpClient: httpClientBuilder.build() fault",
                      null, MessageReceive_Log);
              return null;
               // MessageReceive_Log.error("["+ messageQueueVO.getQueue_Id()  +"] " + "Внутренняя ошибка - httpClientBuilder.build() не создал клиента. И ещё проблема с syncConnectionManager.shutdown()...");
               // System.err.println("["+ messageQueueVO.getQueue_Id()  +"] " + "Внутренняя ошибка - httpClientBuilder.build() не создал клиента. И ещё проблема с syncConnectionManager.shutdown()..." + e.getMessage()); //e.printStackTrace();
      }


        return ApiRestHttpClient  ;
   }
/*
    private void registerTlsScheme(SchemeLayeredSocketFactory factory, int port) {
        Scheme sch = new Scheme(HTTPS, port, factory);
        client.getConnectionManager().getSchemeRegistry().register(sch);
    }
*/
// Собирает ответ для дубликата ТЕМИ ЖЕ ветками, что и performMessage:
//   A) Link_Queue_Id != null, !NoWait4Sender, есть AckAnswXSLT -> Confirmation порождённого OUT (по Link_Queue_Id) + AckAnswXSLT
//   B) Link_Queue_Id != null, есть PostExec + MsgAnswXSLT + ExeMetodPostExec -> Confirmation, перезаписанный post-обработчиком
//      (в performMessage он читается по ЕГО Queue_Id, строка 771) + MsgAnswXSLT
//   C) иначе (в т.ч. Link_Queue_Id == null) -> Confirmation самого сообщения + AckXSLT
// ownerQueueId / ownerLinkQueueId - Queue_Id и Link_Queue_Id ПЕРВОГО экземпляра сообщенгия (из записи кеша).
// Возврат: 0 - XML_MsgResponse заполнен; < 0 - ответ получить не удалось (вызывающий обработает запрос заново).

    private enum DupXslt { ACK, ACK_ANSW, MSG_ANSW }

    public long performDuplicate(MessageDetails Message, MessageQueueVO messageQueueVO, TheadDataAccess theadDataAccess,
                                 long ownerQueueId, Long ownerLinkQueueId,
                                 StringBuilder ConvXMLuseXSLTerr, Logger MessageReceive_Log) {
        long Queue_Id = messageQueueVO.getQueue_Id();

        int Template_Id = MessageRepositoryHelper.look4MessageTemplateVO_2_Perform(Queue_Id, messageQueueVO.getOperation_Id(),
                messageQueueVO.getMsgDirection_Id(), messageQueueVO.getSubSys_Cod(), MessageReceive_Log);
        if ( Template_Id < 0 ) return -71L;
        MessageTemplate4Perform tpl = new MessageTemplate4Perform(MessageTemplate.AllMessageTemplate.get(Template_Id), Queue_Id, MessageReceive_Log);

        long readFrom_MessageQueueId = ownerQueueId;      // чей Confirmation читать ( по умолчанию Confirmation
        DupXslt xslt = DupXslt.ACK;

        if ( ownerLinkQueueId != null ) {  // у первого экземпляра было связанное OUT-сообщение
            boolean is_NoWait4Sender = MessageRepositoryHelper.isNoWaitSender4MessageTypeURL_SOAP_Ack_2_Operation(
                    Queue_Id, messageQueueVO.getOperation_Id(), MessageReceive_Log);
            if ( !is_NoWait4Sender && tpl.getAckAnswXSLT() != null ) {            // A
                readFrom_MessageQueueId = ownerLinkQueueId;
                xslt = DupXslt.ACK_ANSW;
            }
            else if ( tpl.getConfigPostExec() != null && tpl.getMsgAnswXSLT() != null
                    && tpl.getPropExeMetodPostExec() != null ) {                // B
                xslt = DupXslt.MSG_ANSW;
            }
        }

        // ReadConfirmation очищает Message.XML_MsgConfirmation и помещает туда Confirmation, считанный из БД
        if ( MessageUtils.ReadConfirmation(theadDataAccess, readFrom_MessageQueueId, Message, MessageReceive_Log) < 1 ) return -72L;

        Message.XML_MsgResponse.setLength(0);
        String passed;
        try {
            passed = dupTransform(xslt, tpl, Queue_Id, Message, ConvXMLuseXSLTerr, MessageReceive_Log);
        } catch ( SaxonApiException e ) {
            return -73L;
        }
        if ( passed == null || passed.equals(XMLchars.EmptyXSLT_Result) ) return -73L;
        Message.XML_MsgResponse.append(passed);
        return 0L;
    }

    private String dupTransform(DupXslt k, MessageTemplate4Perform t, Long Queue_Id, MessageDetails Message,
                                StringBuilder ConvXMLuseXSLTerr, Logger log) throws SaxonApiException {
        String confirmation = Message.XML_MsgConfirmation.toString();
        switch ( k ) {
            case ACK_ANSW:
                return XMLutils.ConvXMLuseXSLT30(Queue_Id, confirmation,
                        t.getAckAnswXSLT_processor(), t.getAckAnswXSLT_xsltCompiler(), t.getAckAnswXSLT_xslt30Transformer(),
                        t.getAckAnswXSLT(), Message.MsgReason, ConvXMLuseXSLTerr, log, t.getIsDebugged());
            case MSG_ANSW:
                return XMLutils.ConvXMLuseXSLT30(Queue_Id, confirmation,
                        t.getMsgAnswXSLT_processor(), t.getMsgAnswXSLT_xsltCompiler(), t.getMsgAnswXSLT_xslt30Transformer(),
                        t.getMsgAnswXSLT(), Message.MsgReason, ConvXMLuseXSLTerr, log, t.getIsDebugged());
            default: // ACK
                if ( t.getAckXSLT() == null ) return confirmation;   // как в performMessage: без преобразования
                return XMLutils.ConvXMLuseXSLT30(Queue_Id, confirmation,
                        t.getAckXSLT_processor(), t.getAckXSLT_xsltCompiler(), t.getAckXSLT_xslt30Transformer(),
                        t.getAckXSLT(), Message.MsgReason, ConvXMLuseXSLTerr, log, t.getIsDebugged());
        }
    }


}
