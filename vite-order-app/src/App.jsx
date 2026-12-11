import { useState, useEffect } from 'react';
import './App.css';

const API_BASE = window.location.port === '5173' ? 'http://34.207.229.70:8080' : '';

function App() {
  // 1. ESTADOS GLOBALES Y NAVEGACIÓN
  const [backendStatus, setBackendStatus] = useState('Verificando...');
  const [page, setPage] = useState('HOME');
  const [adminTab, setAdminTab] = useState('BANDEJA'); // BANDEJA | RABBITMQ | KAFKA

  // 2. ESTADOS DE DATOS (BD, Kafka UI y JWT)
  const [pendingLoans, setPendingLoans] = useState([]);
  const [history, setHistory] = useState([]);
  const [jwtToken, setJwtToken] = useState(localStorage.getItem('token') || '');
  const [kafkaKey, setKafkaKey] = useState(0);

  // 3. ESTADOS ADMINISTRACIÓN RABBITMQ & KAFKA
  const [rbQueue, setRbQueue] = useState('');
  const [rbExchange, setRbExchange] = useState('');
  const [rbExchangeType, setRbExchangeType] = useState('direct');
  const [rbRoutingKey, setRbRoutingKey] = useState('');
  const [kfTopic, setKfTopic] = useState('');
  const [kfPartitions, setKfPartitions] = useState(3);
  const [kfRetention, setKfRetention] = useState('86400000');
  const [adminFeedback, setAdminFeedback] = useState('');

  // 4. ESTADOS DE AUTENTICACIÓN Y FORMULARIO CLIENTE
  const [clientRutLogin, setClientRutLogin] = useState('');
  const [clientPassLogin, setClientPassLogin] = useState('');
  const [clientAuthError, setClientAuthError] = useState('');
  const [rut, setRut] = useState('');
  const [fullName, setFullName] = useState('');
  const [clientType, setClientType] = useState('Persona Natural');
  const [nationality, setNationality] = useState('Chileno');
  const [income, setIncome] = useState('');
  const [amount, setAmount] = useState('');
  const [installments, setInstallments] = useState('');

  // 5. ESTADOS DEL PANEL ADMINISTRADOR
  const [adminUser, setAdminUser] = useState('');
  const [adminPass, setAdminPass] = useState('');
  const [authError, setAuthError] = useState('');

  // 6. CONEXIÓN AL BACKEND (JWT)
  const fetchPendingLoans = async () => {
    try {
      const res = await fetch(`${API_BASE}/api/loans/pending`, {
        headers: { 'Authorization': `Bearer ${jwtToken}` }
      });
      if (res.ok) setPendingLoans(await res.json());
    } catch (error) {
      console.error('Error cargando pendientes');
    }
  };

  const fetchData = async () => {
    try {
      const resStatus = await fetch(`${API_BASE}/api/loans/status`);
      if (resStatus.ok) setBackendStatus('Conectado a Servidor Central');
      if (jwtToken) fetchPendingLoans();
    } catch {
      setBackendStatus('Servidor Central Desconectado');
    }
  };

  useEffect(() => {
    fetchData();
    const interval = setInterval(fetchData, 3000);
    return () => clearInterval(interval);
  }, [jwtToken]);

  const handleClientLogin = (e) => {
    e.preventDefault();
    if (!clientRutLogin || !clientPassLogin) return setClientAuthError('Ingrese su RUT y Clave Digital');
    setRut(clientRutLogin);
    setClientAuthError('');
    setPage('CLIENTE_FORM');
  };

  const handleClientSubmit = async (e) => {
    e.preventDefault();
    if (!rut || !fullName || !income || !amount || !installments) return alert('Complete todos los campos.');
    try {
      await fetch(`${API_BASE}/api/loans/request`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ rut, fullName, clientType, nationality, income, amount, installments }),
      });
      alert('🔒 Solicitud encriptada y enviada exitosamente al Servidor Central.');
      navigateTo('HOME');
    } catch {
      alert('Error guardando en la base de datos');
    }
  };

  const handleAdminAction = async (loan, forcedStatus, branchType) => {
    try {
      const response = await fetch(`${API_BASE}/api/loans/process/${loan.id}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${jwtToken}` },
        body: JSON.stringify({ status: forcedStatus, clientType: branchType }),
      });
      if (response.ok) {
        const data = await response.json();
        setHistory(prev => [{ id: Date.now(), status: forcedStatus, branch: branchType, details: data.message }, ...prev]);
        fetchData();
        setTimeout(() => setKafkaKey(prev => prev + 1), 1500);
      } else {
        alert('Sesión expirada o no autorizada.');
        handleLogout();
      }
    } catch {
      alert('Error de conexión con el servidor.');
    }
  };

  const handleForceDlq = async () => {
    try {
      const response = await fetch(`${API_BASE}/api/loans/force-dlq-test`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${jwtToken}` },
        body: JSON.stringify({ rut: '99.999.999-9' }),
      });
      if (response.ok) {
        alert('⚡ Evento publicado en tópico prestamos-alertas (Kafka) y cola loans.dlq (RabbitMQ).');
        fetchData();
        setTimeout(() => setKafkaKey(prev => prev + 1), 1500);
      }
    } catch {
      alert('Error al simular alerta.');
    }
  };

  // Llamadas al Microservicio Administrador (RabbitMQ & Kafka)
  const callAdminApi = async (url, method, body = null) => {
    try {
      const opts = {
        method,
        headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${jwtToken}` }
      };
      if (body) opts.body = JSON.stringify(body);
      const res = await fetch(`${API_BASE}${url}`, opts);
      const data = await res.json();
      setAdminFeedback(data.message || data.error || 'Operación ejecutada');
      setTimeout(() => setKafkaKey(prev => prev + 1), 1200);
    } catch {
      setAdminFeedback('Error ejecutando operación administrativa en el clúster.');
    }
  };

  const handleAdminLogin = async (e) => {
    e.preventDefault();
    try {
      const res = await fetch(`${API_BASE}/api/auth/login`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username: adminUser, password: adminPass })
      });
      if (res.ok) {
        const data = await res.json();
        setJwtToken(data.token);
        localStorage.setItem('token', data.token);
        setAuthError('');
        setPage('ADMIN_DASHBOARD');
        fetchPendingLoans();
      } else {
        setAuthError('Credenciales incorrectas');
      }
    } catch {
      setAuthError('Error conectando al servidor de autenticación');
    }
  };

  const handleLogout = () => {
    setJwtToken('');
    localStorage.removeItem('token');
    navigateTo('HOME');
  };

  const formatRut = (value) => {
    let clean = value.replace(/[^0-9kK]/g, '').toUpperCase();
    if (clean.length > 1) {
      return `${clean.slice(0, -1).replace(/\B(?=(\d{3})+(?!\d))/g, '.')}-${clean.slice(-1)}`;
    }
    return clean;
  };

  const navigateTo = (destination) => {
    setRut(''); setFullName(''); setIncome(''); setAmount(''); setInstallments('');
    setClientRutLogin(''); setClientPassLogin(''); setClientAuthError('');
    setAdminUser(''); setAdminPass(''); setAuthError(''); setPage(destination);
  };

  return (
    <div style={{ maxWidth: '1150px', margin: '0 auto', padding: '20px', fontFamily: 'Arial, sans-serif', color: '#333' }}>
      <div style={{ textAlign: 'center', marginBottom: '25px', padding: '20px', backgroundColor: '#f8f9fa', borderRadius: '10px', borderBottom: '4px solid #0056b3' }}>
        <h1 style={{ margin: 0, color: '#0056b3', fontSize: '28px' }}>🏦 Banco Central — Arquitectura Cloud Native</h1>
        <p style={{ margin: '5px 0 0 0', fontSize: '16px', color: '#666' }}>Clúster Apache Kafka (3 Brokers), Clúster RabbitMQ (DLQ), Seguridad IDaaS JWT & AWS RDS</p>
      </div>

      <div style={{ textAlign: 'center', padding: '10px', marginBottom: '25px', backgroundColor: backendStatus.includes('Desconectado') ? '#ffcccc' : '#d4edda', color: backendStatus.includes('Desconectado') ? '#cc0000' : '#155724', borderRadius: '8px', fontWeight: 'bold' }}>
        {backendStatus}
      </div>

      {page === 'HOME' && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: '15px', alignItems: 'center', marginTop: '40px' }}>
          <h2>Seleccione su portal de acceso:</h2>
          <button onClick={() => navigateTo('CLIENTE_LOGIN')} style={btnLargeBlue}>👤 Portal Personas (Solicitud Crédito)</button>
          <button onClick={() => navigateTo('ADMIN_LOGIN')} style={btnLargeDark}>🛡️ Intranet Ejecutivos & Admin Brokers (JWT)</button>
        </div>
      )}

      {page === 'CLIENTE_LOGIN' && (
        <div style={{ ...cardStyle, maxWidth: '420px', margin: '0 auto' }}>
          <button onClick={() => navigateTo('HOME')} style={btnBack}>← Volver</button>
          <h2 style={{ textAlign: 'center', color: '#0056b3', marginTop: 0 }}>🔑 Banca en Línea</h2>
          <form onSubmit={handleClientLogin} style={{ display: 'flex', flexDirection: 'column', gap: '15px' }}>
            <div>
              <label style={labelStyle}>RUT Cliente:</label>
              <input type="text" placeholder="12.345.678-9" value={clientRutLogin} onChange={(e) => setClientRutLogin(formatRut(e.target.value))} style={inputStyle} maxLength={12} required />
            </div>
            <div>
              <label style={labelStyle}>Clave Internet / Pass:</label>
              <input type="password" placeholder="••••••••" value={clientPassLogin} onChange={(e) => setClientPassLogin(e.target.value)} style={inputStyle} required />
            </div>
            {clientAuthError && <span style={{ color: 'red', fontSize: '14px', textAlign: 'center' }}>{clientAuthError}</span>}
            <button type="submit" style={btnSubmit}>Ingresar a Portal Créditos</button>
          </form>
        </div>
      )}

      {page === 'CLIENTE_FORM' && (
        <div style={cardStyle}>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '20px' }}>
            <h2 style={{ color: '#0056b3', margin: 0 }}>Ficha de Solicitud de Crédito</h2>
            <button onClick={() => navigateTo('HOME')} style={btnBackDark}>Cerrar Sesión Cliente</button>
          </div>
          <form onSubmit={handleClientSubmit} style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '15px' }}>
            <div style={{ display: 'flex', flexDirection: 'column', gridColumn: '1 / -1' }}>
              <label style={labelStyle}>Perfil de Cliente:</label>
              <select value={clientType} onChange={(e) => setClientType(e.target.value)} style={inputStyle}>
                <option>Persona Natural</option><option>Pyme / Pequeña Empresa</option>
              </select>
            </div>
            <div style={{ display: 'flex', flexDirection: 'column' }}>
              <label style={labelStyle}>RUT Cliente (Verificado):</label>
              <input type="text" value={rut} style={{ ...inputStyle, backgroundColor: '#e9ecef' }} readOnly />
            </div>
            <div style={{ display: 'flex', flexDirection: 'column' }}>
              <label style={labelStyle}>Nombre Completo o Razón Social:</label>
              <input type="text" value={fullName} onChange={(e) => setFullName(e.target.value)} style={inputStyle} required />
            </div>
            <div style={{ display: 'flex', flexDirection: 'column' }}>
              <label style={labelStyle}>Nacionalidad:</label>
              <select value={nationality} onChange={(e) => setNationality(e.target.value)} style={inputStyle}>
                <option>Chileno</option><option>Extranjero</option>
              </select>
            </div>
            <div style={{ display: 'flex', flexDirection: 'column' }}>
              <label style={labelStyle}>Ingreso Mensual ($):</label>
              <input type="number" value={income} onChange={(e) => setIncome(e.target.value)} style={inputStyle} required />
            </div>
            <div style={{ display: 'flex', flexDirection: 'column' }}>
              <label style={labelStyle}>Monto Solicitado ($):</label>
              <input type="number" value={amount} onChange={(e) => setAmount(e.target.value)} style={inputStyle} required />
            </div>
            <div style={{ display: 'flex', flexDirection: 'column' }}>
              <label style={labelStyle}>Plazo / Cuotas:</label>
              <select value={installments} onChange={(e) => setInstallments(e.target.value)} style={inputStyle} required>
                <option value="">Seleccione...</option><option value="12">12 meses</option><option value="24">24 meses</option><option value="36">36 meses</option>
              </select>
            </div>
            <div style={{ gridColumn: '1 / -1', marginTop: '15px' }}>
              <button type="submit" style={btnSubmit}>Enviar Solicitud a Evaluación Central</button>
            </div>
          </form>
        </div>
      )}

      {page === 'ADMIN_LOGIN' && (
        <div style={{ ...cardStyle, maxWidth: '400px', margin: '0 auto' }}>
          <button onClick={() => navigateTo('HOME')} style={btnBack}>← Volver</button>
          <h2 style={{ textAlign: 'center', color: '#343a40' }}>Acceso IDaaS (JWT)</h2>
          <form onSubmit={handleAdminLogin} style={{ display: 'flex', flexDirection: 'column', gap: '15px' }}>
            <input type="text" placeholder="Usuario (admin)" value={adminUser} onChange={(e) => setAdminUser(e.target.value)} style={inputStyle} />
            <input type="password" placeholder="Contraseña (duoc2026)" value={adminPass} onChange={(e) => setAdminPass(e.target.value)} style={inputStyle} />
            {authError && <span style={{ color: 'red', fontSize: '14px', textAlign: 'center' }}>{authError}</span>}
            <button type="submit" style={btnSubmitDark}>Autenticar Token</button>
          </form>
        </div>
      )}

      {page === 'ADMIN_DASHBOARD' && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: '20px' }}>
          {/* BARRA DE NAVEGACIÓN INTERNA DEL ADMINISTRADOR */}
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: '10px', backgroundColor: '#fff', padding: '15px 20px', borderRadius: '10px', boxShadow: '0 2px 6px rgba(0,0,0,0.08)' }}>
            <div style={{ display: 'flex', gap: '10px', flexWrap: 'wrap' }}>
              <button onClick={() => setAdminTab('BANDEJA')} style={{ ...btnApprove, backgroundColor: adminTab === 'BANDEJA' ? '#0056b3' : '#6c757d' }}>📋 Bandeja Créditos & Kafka UI</button>
              <button onClick={() => setAdminTab('RABBITMQ')} style={{ ...btnApprove, backgroundColor: adminTab === 'RABBITMQ' ? '#fd7e14' : '#6c757d' }}>🐇 Admin Clúster RabbitMQ</button>
              <button onClick={() => setAdminTab('KAFKA')} style={{ ...btnApprove, backgroundColor: adminTab === 'KAFKA' ? '#17a2b8' : '#6c757d' }}>⚡ Admin Clúster Kafka (API)</button>
            </div>
            <button onClick={handleLogout} style={btnBackDark}>Cerrar Sesión</button>
          </div>

          {adminFeedback && (
            <div style={{ padding: '12px 16px', backgroundColor: '#e2e8f0', borderLeft: '4px solid #0056b3', borderRadius: '6px', fontWeight: 'bold' }}>
              ℹ️ {adminFeedback}
            </div>
          )}

          {/* VISTA 1: BANDEJA DE CRÉDITOS + VISOR KAFKA UI */}
          {adminTab === 'BANDEJA' && (
            <>
              <div style={cardStyle}>
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '20px' }}>
                  <h2 style={{ color: '#0056b3', margin: 0 }}>Bandeja de Enrutamiento de Créditos (Segura con JWT)</h2>
                  <button onClick={handleForceDlq} style={{ ...btnApprove, backgroundColor: '#fd7e14' }}>⚡ Simular Alerta Kafka & DLQ</button>
                </div>
                {pendingLoans.length === 0 ? (
                  <div style={{ padding: '25px', textAlign: 'center', backgroundColor: '#f8f9fa', border: '1px dashed #ccc' }}>No hay solicitudes pendientes en AWS RDS.</div>
                ) : (
                  <table style={{ width: '100%', borderCollapse: 'collapse' }}>
                    <thead>
                      <tr style={{ backgroundColor: '#343a40', color: '#fff', textAlign: 'left' }}>
                        <th style={thStyle}>RUT</th><th style={thStyle}>Cliente / Perfil</th><th style={thStyle}>Solicita</th><th style={thStyle}>Aprobación y Derivación</th>
                      </tr>
                    </thead>
                    <tbody>
                      {pendingLoans.map(loan => (
                        <tr key={loan.id} style={{ borderBottom: '1px solid #dee2e6' }}>
                          <td style={tdStyle}>{loan.rut}</td>
                          <td style={tdStyle}><strong>{loan.fullName}</strong><br /><span style={{ color: '#0056b3' }}>{loan.clientType}</span></td>
                          <td style={tdStyle}>${parseInt(loan.amount).toLocaleString('es-CL')}</td>
                          <td style={tdStyle}>
                            <div style={{ display: 'flex', gap: '5px', flexWrap: 'wrap' }}>
                              <button onClick={() => handleAdminAction(loan, 'APROBADO', 'Persona')} style={{ ...btnApprove, backgroundColor: '#17a2b8' }}>👤 Aprobar Personas</button>
                              <button onClick={() => handleAdminAction(loan, 'APROBADO', 'Pyme')} style={{ ...btnApprove, backgroundColor: '#6610f2' }}>🏢 Aprobar Pymes</button>
                              <button onClick={() => handleAdminAction(loan, 'RECHAZADO', 'N/A')} style={btnReject}>❌ Rechazar (DLQ)</button>
                            </div>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
              </div>

              <div style={cardStyle}>
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '15px' }}>
                  <div>
                    <h2 style={{ color: '#0056b3', margin: 0 }}>⚡ Monitor en Tiempo Real — Clúster Apache Kafka</h2>
                    <p style={{ color: '#666', margin: '5px 0 0 0' }}>3 Brokers + 3 Zookeepers • Tópicos: <strong>prestamos-eventos</strong> y <strong>prestamos-alertas</strong></p>
                  </div>
                  <div style={{ display: 'flex', gap: '10px' }}>
                    <button onClick={() => setKafkaKey(prev => prev + 1)} style={{ ...btnApprove, backgroundColor: '#17a2b8' }}>🔄 Refrescar</button>
                    <a href="/kafka-ui/" target="_blank" rel="noopener noreferrer" style={{ ...btnApprove, backgroundColor: '#343a40', textDecoration: 'none' }}>Abrir completo ↗</a>
                  </div>
                </div>
                <iframe key={kafkaKey} src="/kafka-ui/" title="UI for Apache Kafka" style={{ width: '100%', height: '580px', border: '1px solid #dee2e6', borderRadius: '8px' }} />
              </div>
            </>
          )}

          {/* VISTA 2: MICROSERVICIO ADMINISTRADOR DE RABBITMQ */}
          {adminTab === 'RABBITMQ' && (
            <div style={cardStyle}>
              <h2 style={{ color: '#fd7e14', marginTop: 0 }}>🐇 Administración de Clúster RabbitMQ (Colas, Exchanges y Bindings)</h2>
              <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '20px' }}>
                <div style={{ padding: '15px', border: '1px solid #dee2e6', borderRadius: '8px' }}>
                  <h3>1. Gestión de Colas (Queues)</h3>
                  <input type="text" placeholder="Nombre de cola (ej: cola.auditoria)" value={rbQueue} onChange={e => setRbQueue(e.target.value)} style={{ ...inputStyle, marginBottom: '10px' }} />
                  <div style={{ display: 'flex', gap: '10px' }}>
                    <button onClick={() => callAdminApi('/api/admin/rabbitmq/queues', 'POST', { name: rbQueue })} style={{ ...btnApprove, backgroundColor: '#28a745' }}>+ Crear Cola</button>
                    <button onClick={() => callAdminApi(`/api/admin/rabbitmq/queues/${rbQueue}`, 'DELETE')} style={btnReject}>Eliminar Cola</button>
                  </div>
                </div>

                <div style={{ padding: '15px', border: '1px solid #dee2e6', borderRadius: '8px' }}>
                  <h3>2. Gestión de Exchanges</h3>
                  <input type="text" placeholder="Nombre exchange (ej: ex.creditos)" value={rbExchange} onChange={e => setRbExchange(e.target.value)} style={{ ...inputStyle, marginBottom: '10px' }} />
                  <select value={rbExchangeType} onChange={e => setRbExchangeType(e.target.value)} style={{ ...inputStyle, marginBottom: '10px' }}>
                    <option value="direct">direct</option><option value="topic">topic</option><option value="fanout">fanout</option>
                  </select>
                  <div style={{ display: 'flex', gap: '10px' }}>
                    <button onClick={() => callAdminApi('/api/admin/rabbitmq/exchanges', 'POST', { name: rbExchange, type: rbExchangeType })} style={{ ...btnApprove, backgroundColor: '#28a745' }}>+ Crear Exchange</button>
                    <button onClick={() => callAdminApi(`/api/admin/rabbitmq/exchanges/${rbExchange}`, 'DELETE')} style={btnReject}>Eliminar Exchange</button>
                  </div>
                </div>

                <div style={{ padding: '15px', border: '1px solid #dee2e6', borderRadius: '8px', gridColumn: '1 / -1' }}>
                  <h3>3. Vincular Cola y Exchange (Binding)</h3>
                  <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr auto', gap: '10px' }}>
                    <input type="text" placeholder="Exchange origen" value={rbExchange} onChange={e => setRbExchange(e.target.value)} style={inputStyle} />
                    <input type="text" placeholder="Cola destino" value={rbQueue} onChange={e => setRbQueue(e.target.value)} style={inputStyle} />
                    <input type="text" placeholder="Routing Key (ej: credito.ok)" value={rbRoutingKey} onChange={e => setRbRoutingKey(e.target.value)} style={inputStyle} />
                    <button onClick={() => callAdminApi('/api/admin/rabbitmq/bindings', 'POST', { exchange: rbExchange, queue: rbQueue, routingKey: rbRoutingKey })} style={{ ...btnApprove, backgroundColor: '#0056b3' }}>🔗 Crear Binding</button>
                  </div>
                </div>
              </div>
            </div>
          )}

          {/* VISTA 3: MICROSERVICIO ADMINISTRADOR DE APACHE KAFKA */}
          {adminTab === 'KAFKA' && (
            <div style={cardStyle}>
              <h2 style={{ color: '#17a2b8', marginTop: 0 }}>⚡ Administración Programática de Tópicos Apache Kafka</h2>
              <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '20px' }}>
                <div style={{ padding: '15px', border: '1px solid #dee2e6', borderRadius: '8px' }}>
                  <h3>1. Crear / Eliminar Tópico</h3>
                  <input type="text" placeholder="Nombre tópico (ej: prestamos-auditoria)" value={kfTopic} onChange={e => setKfTopic(e.target.value)} style={{ ...inputStyle, marginBottom: '10px' }} />
                  <input type="number" placeholder="Particiones (3)" value={kfPartitions} onChange={e => setKfPartitions(e.target.value)} style={{ ...inputStyle, marginBottom: '10px' }} />
                  <div style={{ display: 'flex', gap: '10px' }}>
                    <button onClick={() => callAdminApi('/api/admin/kafka/topics', 'POST', { name: kfTopic, partitions: kfPartitions, replication: 2 })} style={{ ...btnApprove, backgroundColor: '#28a745' }}>+ Crear Tópico</button>
                    <button onClick={() => callAdminApi(`/api/admin/kafka/topics/${kfTopic}`, 'DELETE')} style={btnReject}>Eliminar Tópico</button>
                  </div>
                </div>

                <div style={{ padding: '15px', border: '1px solid #dee2e6', borderRadius: '8px' }}>
                  <h3>2. Modificar Configuración (retention.ms)</h3>
                  <input type="text" placeholder="Tópico existente" value={kfTopic} onChange={e => setKfTopic(e.target.value)} style={{ ...inputStyle, marginBottom: '10px' }} />
                  <input type="text" placeholder="Valor retention.ms (ej: 86400000)" value={kfRetention} onChange={e => setKfRetention(e.target.value)} style={{ ...inputStyle, marginBottom: '10px' }} />
                  <button onClick={() => callAdminApi(`/api/admin/kafka/topics/${kfTopic}/config`, 'PUT', { key: 'retention.ms', value: kfRetention })} style={{ ...btnApprove, backgroundColor: '#0056b3' }}>⚙️ Actualizar Configuración</button>
                </div>
              </div>
            </div>
          )}
        </div>
      )}

      {history.length > 0 && page !== 'CLIENTE_LOGIN' && page !== 'CLIENTE_FORM' && page !== 'ADMIN_LOGIN' && (
        <div style={{ ...cardStyle, marginTop: '25px' }}>
          <h3 style={{ marginTop: 0 }}>Registro Histórico de Eventos Procesados</h3>
          <ul style={{ listStyle: 'none', padding: 0, margin: 0 }}>
            {history.map((item) => (
              <li key={item.id} style={{ padding: '12px', marginBottom: '8px', borderRadius: '5px', backgroundColor: item.status === 'RECHAZADO' ? '#f8d7da' : '#d4edda', color: item.status === 'RECHAZADO' ? '#721c24' : '#155724' }}>
                {item.branch === 'Pyme' ? '🏢 ' : (item.branch === 'Persona' ? '👤 ' : '❌ ')} {item.details}
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}

const inputStyle = { padding: '10px', fontSize: '14px', borderRadius: '5px', border: '1px solid #ccc', width: '100%', boxSizing: 'border-box' };
const labelStyle = { fontWeight: 'bold', marginBottom: '5px', display: 'block' };
const cardStyle = { backgroundColor: '#fff', padding: '25px', borderRadius: '10px', boxShadow: '0 4px 10px rgba(0,0,0,0.08)' };
const btnLargeBlue = { width: '360px', padding: '15px', fontSize: '17px', cursor: 'pointer', backgroundColor: '#007bff', color: '#fff', border: 'none', borderRadius: '8px' };
const btnLargeDark = { ...btnLargeBlue, backgroundColor: '#343a40' };
const btnSubmit = { width: '100%', padding: '14px', fontSize: '16px', backgroundColor: '#28a745', color: '#fff', border: 'none', borderRadius: '5px', cursor: 'pointer', fontWeight: 'bold' };
const btnSubmitDark = { ...btnSubmit, backgroundColor: '#343a40' };
const btnBack = { marginBottom: '15px', padding: '8px 14px', cursor: 'pointer', border: '1px solid #ccc', borderRadius: '5px', background: '#f8f9fa' };
const btnBackDark = { padding: '8px 14px', cursor: 'pointer', backgroundColor: '#6c757d', color: '#fff', border: 'none', borderRadius: '5px' };
const thStyle = { padding: '12px 10px' };
const tdStyle = { padding: '12px 10px', verticalAlign: 'middle' };
const btnApprove = { padding: '9px 14px', color: '#fff', border: 'none', borderRadius: '4px', cursor: 'pointer', fontWeight: 'bold' };
const btnReject = { ...btnApprove, backgroundColor: '#dc3545' };

export default App;