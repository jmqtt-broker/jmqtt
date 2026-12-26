import { useState, useEffect } from 'react';
import { BrowserRouter, Routes, Route, Navigate, useNavigate } from 'react-router-dom';
import Sidebar from './components/Sidebar';
import Header from './components/Header';
import Dashboard from './pages/Dashboard';
import UserManagement from './pages/UserManagement';
import ClientManagement from './pages/ClientManagement';
import ClientDetail from './pages/ClientDetail';
import TopicTree from './pages/TopicTree';
import RetainedMessages from './pages/RetainedMessages';
import OfflineMessages from './pages/OfflineMessages';
import ClusterNodes from './pages/ClusterNodes';
import MessageMetrics from './pages/MessageMetrics';
import MqttConfig from './pages/MqttConfig';
import DataBridge from './pages/DataBridge';
import DelayedMessages from './pages/DelayedMessages';
import BlacklistManagement from './pages/BlacklistManagement';
import AclManagement from './pages/AclManagement';
import Login from './pages/Login';
import { login as apiLogin, logout as apiLogout, getMe, UserInfo } from './api';

const BROKER_NAME = 'JMQ';

function AppContent() {
  const [selectedVersion, setSelectedVersion] = useState('5.0');
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [isLoggedIn, setIsLoggedIn] = useState<boolean | null>(null);
  const [userInfo, setUserInfo] = useState<UserInfo | null>(null);
  const navigate = useNavigate();

  useEffect(() => {
    getMe()
      .then((user: UserInfo) => {
        localStorage.setItem('jmqtt_username', user.username);
        setUserInfo(user);
        setIsLoggedIn(true);
      })
      .catch(() => setIsLoggedIn(false));
  }, []);

  const handleLogin = async (username: string, password: string): Promise<string | null> => {
    try {
      const info: UserInfo = await apiLogin(username, password);
      localStorage.setItem('jmqtt_username', info.username);
      setUserInfo(info);
      setIsLoggedIn(true);
      navigate('/monitor/dashboard');
      return null;
    } catch (err) {
      return err instanceof Error ? err.message : '登录失败';
    }
  };

  const handleLogout = async () => {
    try {
      await apiLogout();
    } catch {
      // ignore
    }
    localStorage.removeItem('jmqtt_username');
    setUserInfo(null);
    setIsLoggedIn(false);
    navigate('/login');
  };

  if (isLoggedIn === null) {
    return (
      <div className="min-h-screen bg-slate-950 flex items-center justify-center">
        <div className="flex items-center gap-3 text-slate-400">
          <svg className="animate-spin h-6 w-6" viewBox="0 0 24 24">
            <circle className="opacity-25" cx="12" cy="12" r="10" stroke="currentColor" strokeWidth="4" fill="none" />
            <path className="opacity-75" fill="currentColor" d="M4 12a8 8 0 018-8V0C5.373 0 0 5.373 0 12h4z" />
          </svg>
          <span>加载中...</span>
        </div>
      </div>
    );
  }

  if (!isLoggedIn) {
    return (
      <Routes>
        <Route path="/login" element={<Login onLogin={handleLogin} />} />
        <Route path="*" element={<Navigate to="/login" replace />} />
      </Routes>
    );
  }

  return (
    <div className="min-h-screen bg-slate-950 flex">
      <Sidebar
        collapsed={sidebarCollapsed}
        onToggle={() => setSidebarCollapsed(!sidebarCollapsed)}
        brokerName={BROKER_NAME}
      />
      <div className={`flex-1 flex flex-col h-screen transition-all duration-300 ${sidebarCollapsed ? 'ml-16' : 'ml-64'}`}>
        <Header
          selectedVersion={selectedVersion}
          onVersionChange={setSelectedVersion}
          brokerName={BROKER_NAME}
          userInfo={userInfo}
          onLogout={handleLogout}
        />
        <main className="flex-1 overflow-y-auto p-6">
          <Routes>
            <Route path="/" element={<Navigate to="/monitor/dashboard" replace />} />
            <Route path="/login" element={<Navigate to="/monitor/dashboard" replace />} />
            <Route path="/monitor/dashboard" element={<Dashboard />} />
            <Route path="/monitor/clients" element={<ClientManagement />} />
            <Route path="/monitor/clients/:clientId" element={<ClientDetail />} />
            <Route path="/monitor/topics" element={<TopicTree />} />
            <Route path="/monitor/retained" element={<RetainedMessages />} />
            <Route path="/monitor/offline" element={<OfflineMessages />} />
            <Route path="/monitor/delayed" element={<DelayedMessages />} />
            <Route path="/monitor/nodes" element={<ClusterNodes />} />
            <Route path="/monitor/metrics" element={<MessageMetrics />} />
            <Route path="/bridge" element={<DataBridge />} />
            <Route path="/settings/users" element={<UserManagement />} />
            <Route path="/settings/mqtt" element={<MqttConfig />} />
            <Route path="/settings/blacklist" element={<BlacklistManagement />} />
            <Route path="/settings/acl" element={<AclManagement />} />
          </Routes>
        </main>
      </div>
    </div>
  );
}

function App() {
  return (
    <BrowserRouter basename='/'>
      <AppContent />
    </BrowserRouter>
  );
}

export default App;
