use std::{
    any::{Any, TypeId},
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Key {
    pub id: TypeId,
    pub name: &'static str,
}

pub fn key<T: 'static>() -> Key {
    Key {
        id: TypeId::of::<T>(),
        name: std::any::type_name::<T>(),
    }
}

impl Key {
    pub fn named<T: 'static>(name: &'static str) -> Key {
        Key {
            id: TypeId::of::<T>(),
            name,
        }
    }
}

#[derive(Default)]
pub struct Cx {
    items: Arc<Mutex<HashMap<Key, Arc<dyn Any + Send + Sync>>>>,
}

impl Cx {
    pub fn put<T: Any + Send + Sync>(&mut self, v: T) {
        let mut map = self.items.lock().unwrap();
        map.insert(key::<T>(), Arc::new(v));
    }

    pub fn get<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        let map = self.items.lock().unwrap();
        map.get(&key::<T>())?.clone().downcast::<T>().ok()
    }

    pub fn put_named<T: Any + Send + Sync>(&mut self, name: &'static str, v: T) {
        let mut map = self.items.lock().unwrap();
        map.insert(Key::named::<T>(name), Arc::new(v));
    }

    pub fn get_named<T: Any + Send + Sync>(&self, name: &'static str) -> Option<Arc<T>> {
        let map = self.items.lock().unwrap();
        map.get(&Key::named::<T>(name))?
            .clone()
            .downcast::<T>()
            .ok()
    }

    pub fn shared(&self) -> Self {
        Self {
            items: Arc::clone(&self.items),
        }
    }

    pub fn fork(&self) -> Self {
        let map = self.items.lock().unwrap().clone();
        Self {
            items: Arc::new(Mutex::new(map)),
        }
    }
}
